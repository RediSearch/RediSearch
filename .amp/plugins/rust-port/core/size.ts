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

export interface Size {
  tokens: number;
  files: { path: string; tokens: number }[];
}

export type Band = 'quiet' | 'large' | 'over' | 'far';

// IDF, query term and empty iterator each needed roughly this much Rust including validation.
const FIXED_BASE = 1000;
const parsers = new Map<string, Promise<Parser>>();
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

/** Use each grammar's WASM, not its native Node addon. Parse errors keep their recovered tree. */
async function parserFor(language: string): Promise<Parser> {
  if (!parsers.has(language))
    parsers.set(
      language,
      (async () => {
        await (initialized ??= Parser.init({
          locateFile: () => fileURLToPath(new URL('../dist/web-tree-sitter.wasm', import.meta.url)),
        }));
        const grammar = await Language.load(
          fileURLToPath(new URL(`../dist/tree-sitter-${language}.wasm`, import.meta.url)),
        );
        return new Parser().setLanguage(grammar);
      })(),
    );
  return parsers.get(language)!;
}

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
  const tree = (await parserFor(language)).parse(source)!;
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

/** Positive per-file growth from the port's original base, with renames matched before clipping. */
export async function measureSize(
  vcs: Vcs,
  profile: Pick<Profile, 'classify'>,
  base: string,
  candidate: string,
): Promise<Size> {
  const excluded = (path: string) =>
    profile.classify(path) === 'generated' || /\.(md|markdown)$/i.test(path);
  const size: Size = { tokens: 0, files: [] };
  for (const { path, oldPath = path } of parseDiff(
    await vcs.diff(base, candidate, { renames: true }),
  )) {
    const before = excluded(oldPath)
      ? 0
      : await countTokens((await vcs.readFileAt(base, oldPath)) ?? '', oldPath);
    const after = excluded(path)
      ? 0
      : await countTokens((await vcs.readFileAt(candidate, path)) ?? '', path);
    const tokens = Math.max(0, after - before);
    if (tokens) {
      size.tokens += tokens;
      size.files.push({ path, tokens });
    }
  }
  size.files.sort((a, b) => b.tokens - a.tokens || a.path.localeCompare(b.path));
  return size;
}

/** Accepted-port quartiles, tightened one step, with boilerplate room for tiny modules. */
export function sizeBand(tokens: number, sourceTokens: number): Band {
  if (tokens <= FIXED_BASE + 3.48 * sourceTokens) return 'quiet';
  if (tokens <= FIXED_BASE + 5.55 * sourceTokens) return 'large';
  if (tokens <= FIXED_BASE + 8.22 * sourceTokens) return 'over';
  return 'far';
}

/** Maintainer-editable wording, increasingly sharp on consecutive claims in the same band. */
export const PRESSURE = {
  large: [
    (f: string) =>
      `this is getting pretty big for what the c does. look at ${f} before adding anything else, i'm sure a good chunk can go`,
    (f: string) =>
      `this is basically the same size as last time. shaving a little off ${f} doesn't change anything, cut whole pieces`,
    (f: string) =>
      `this keeps coming back the same size. stop polishing ${f} and take something out`,
    (f: string) => `we're still here. simplify ${f} before writing any more code`,
  ],
  over: [
    (f: string) =>
      `look, this is way too much code for what the c does. please simplify and minimize ${f}, i'm sure there are cuts you can make`,
    (f: string) =>
      `this is still too much code. trimming ${f} around the edges is not in the spirit of this, remove the layers it doesn't need`,
    (f: string) =>
      `we've been through this. stop moving code around in ${f} and cut whole types, helpers and tests the port doesn't need`,
    (f: string) =>
      `i'm not asking for another tidy-up of ${f}. rethink it, what would this look like with half the code?`,
  ],
  far: [
    (f: string) =>
      `okay this is a problem. nobody is going to review this much code. stop trimming ${f} and rethink it. a human needs to look at this`,
    (f: string) =>
      `look, ${f} is still nowhere near reviewable. stop treating this as room to fill and remove whole pieces. a human needs to decide`,
    (f: string) =>
      `this keeps coming back and it's not getting simpler. start again with what ${f} actually needs to do. this needs a human decision`,
    (f: string) =>
      `enough polishing ${f}. the design is too big, not the formatting. bring a smaller design or leave this for a human`,
  ],
};

/** Quiet claims say nothing; repeated pressure saturates rather than becoming mild again. */
export function sizePressure(size: Size, band: Band, repeats: number): string {
  if (band === 'quiet') return '';
  const files = size.files
    .slice(0, 3)
    .map((f) => `\`${f.path}\``)
    .join(', ');
  const variants = PRESSURE[band];
  return variants[Math.min(repeats, variants.length - 1)](files);
}
