/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 */

/** Private size evidence; none of its measurements belong in a model's brief or result. */
import { extname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { Language, Parser, type Node } from 'web-tree-sitter';
import { parseDiff } from './diff.ts';
import type { Profile, Vcs } from './ports.ts';

export type Band = 'quiet' | 'large' | 'over' | 'far';

// IDF, query term and empty iterator each needed roughly this much Rust including validation.
const FIXED_BASE = 1000;
const parsers: Record<string, Promise<Parser>> = {};
let initialized: Promise<void> | undefined;
const languages: Record<string, string> = {
  '.rs': 'rust',
  '.c': 'c',
  '.h': 'c',
  '.py': 'python',
  '.cpp': 'cpp',
  '.cc': 'cpp',
  '.cxx': 'cpp',
  '.hpp': 'cpp',
  '.hh': 'cpp',
};

/** Concrete leaves, with comments excluded and valid literals atomic, as in the calibration. */
export async function countTokens(source: string, path: string): Promise<number> {
  if (!source || source.includes('\0')) return 0;
  const language = languages[extname(path).toLowerCase()];
  if (!language) {
    // Unsupported text only. Quoted values are atomic; whitespace and comments are free.
    const tokens =
      source.match(
        /\s+|\/\/[^\n]*|\/\*[\s\S]*?\*\/|#[^\n]*|"(?:\\[\s\S]|[^"\\])*"|'(?:\\[\s\S]|[^'\\])*'|\b\d[\w.]*|[\p{L}_][\p{L}\p{N}_]*|[^\s]/gu,
      ) ?? [];
    return tokens.filter((t) => !/^(\s|\/\/|\/\*|#)/.test(t)).length;
  }
  await (initialized ??= Parser.init());
  const parser = await (parsers[language] ??= Language.load(
    fileURLToPath(new URL(`../syntax/tree-sitter-${language}.wasm`, import.meta.url)),
  ).then((grammar) => new Parser().setLanguage(grammar)));
  const tree = parser.parse(source)!;
  let count = 0;
  const pending: Node[] = [tree.rootNode];
  try {
    while (pending.length) {
      const node = pending.pop()!;
      if (/comment/.test(node.type)) continue;
      if (node.isMissing) count++;
      else if (
        (!node.hasError &&
          (/(?:^|_)(?:string|char|integer|float|boolean)_literal$/.test(node.type) ||
            ['string', 'char_literal', 'true', 'false', 'none'].includes(node.type))) ||
        !node.childCount
      ) {
        if (node.endIndex > node.startIndex && node.text.trim()) count++;
      } else for (const child of node.children) pending.push(child);
    }
    return count;
  } finally {
    tree.delete();
  }
}

/** Positive per-file growth, with renames matched before clipping. */
export async function measureSize(
  vcs: Vcs,
  profile: Pick<Profile, 'classify'>,
  base: string,
  candidate: string,
) {
  const excluded = (path: string) =>
    profile.classify(path) === 'generated' || /\.(md|markdown)$/i.test(path);
  const files: { path: string; tokens: number }[] = [];
  for (const { path, oldPath = path } of parseDiff(
    await vcs.diff(base, candidate, { renames: true }),
  )) {
    const after = excluded(path)
      ? 0
      : await countTokens((await vcs.readFileAt(candidate, path)) ?? '', path);
    if (!after) continue;
    const before = excluded(oldPath)
      ? 0
      : await countTokens((await vcs.readFileAt(base, oldPath)) ?? '', oldPath);
    const tokens = Math.max(0, after - before);
    if (tokens) files.push({ path, tokens });
  }
  files.sort((a, b) => b.tokens - a.tokens || a.path.localeCompare(b.path));
  return {
    tokens: files.reduce((sum, f) => sum + f.tokens, 0),
    largest: files.slice(0, 3).map((f) => f.path),
  };
}

// Accepted-port quartiles, tightened one step: the C tokens each band below `far` allows.
const RATIOS = { quiet: 3.48, large: 5.55, over: 8.22 } as const;

/**
 * The most tokens each band below `far` holds: boilerplate room for tiny modules, the C's share,
 * and every token operators granted, which raises all limits alike.
 */
export function sizeLimits(sourceTokens: number, granted = 0) {
  const limit = (band: keyof typeof RATIOS) => FIXED_BASE + granted + RATIOS[band] * sourceTokens;
  return { quiet: limit('quiet'), large: limit('large'), over: limit('over') };
}

export function sizeBand(tokens: number, sourceTokens: number, granted = 0): Band {
  const limits = sizeLimits(sourceTokens, granted);
  return (['quiet', 'large', 'over'] as const).find((band) => tokens <= limits[band]) ?? 'far';
}

/** Maintainer-editable wording, increasingly sharp on consecutive claims in the same band. */
export const PRESSURE = {
  large: [
    "this is getting pretty big for what the c does. look at $files before adding anything else, i'm sure a good chunk can go",
    "this is basically the same size as last time. shaving a little off $files doesn't change anything, cut whole pieces",
    'this keeps coming back the same size. stop polishing $files and take something out',
    "we're still here. simplify $files before writing any more code",
  ],
  over: [
    "look, this is way too much code for what the c does. please simplify and minimize $files, i'm sure there are cuts you can make",
    "this is still too much code. trimming $files around the edges is not in the spirit of this, remove the layers it doesn't need",
    "we've been through this. stop moving code around in $files and cut whole types, helpers and tests the port doesn't need",
    "i'm not asking for another tidy-up of $files. rethink it, what would this look like with half the code?",
  ],
  far: [
    'okay this is a problem. nobody is going to review this much code. stop trimming $files and rethink it. a human needs to look at this',
    'look, $files is still nowhere near reviewable. stop treating this as room to fill and remove whole pieces. a human needs to decide',
    "this keeps coming back and it's not getting simpler. start again with what $files actually needs to do. this needs a human decision",
    'enough polishing $files. the design is too big, not the formatting. bring a smaller design or leave this for a human',
  ],
};

/** Quiet claims say nothing; repeated pressure saturates rather than becoming mild again. */
export function sizePressure(paths: string[], band: Band, repeats: number): string {
  if (band === 'quiet') return '';
  const files = paths.map((path) => `\`${path}\``).join(', ');
  const variants = PRESSURE[band];
  return variants[Math.min(repeats, variants.length - 1)].replaceAll('$files', () => files);
}
