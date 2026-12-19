/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The chunk graph as Graphviz DOT.

use crate::chunk::{Chunk, Graph};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::Path;

/// Files listed in a chunk's label; the rest are counted.
const LISTED_FILES: usize = 3;
const OVER_BUDGET_COLOR: &str = "#f4a09a";
/// Uses of a chunk not ported yet when the user is, crossed through FFI.
const BRIDGED_COLOR: &str = "#c0392b";
const HEADER: &str = r##"digraph chunks {
  rankdir=RL;
  newrank=true;
  node [shape=box, style="rounded,filled", fillcolor=white, fontname=Helvetica, fontsize=10];
  edge [color="#00000060", fontsize=8];
"##;

/// One node per chunk, boxed with the others of its step and labelled with
/// its size and largest files, filled when over one and a half `budget`,
/// pointing to the chunks it uses, dashed when they are not ported first.
/// Edges to earlier steps implied by others are left out. `chunks` are
/// ordered by step.
pub fn dot(graph: &Graph, chunks: &[Chunk], budget: usize) -> String {
    let mut out = String::from(HEADER);
    let mut i = 0;
    for step in chunks.chunk_by(|a, b| a.step == b.step) {
        let n = step[0].step + 1;
        writeln!(out, "  subgraph cluster_step{n} {{").unwrap();
        writeln!(out, "    label=\"step {n}\"; style=dashed; rank=same;").unwrap();
        for chunk in step {
            i += 1;
            let mut files: BTreeMap<&Path, usize> = BTreeMap::new();
            for &s in &chunk.symbols {
                let (file, definition) = graph.symbols[s];
                *files.entry(&file.path).or_default() += definition.lines;
            }
            let mut files: Vec<_> = files.into_iter().collect();
            files.sort_by_key(|&(_, lines)| Reverse(lines));
            let mut label = format!("#{i} · {} lines", chunk.lines);
            for (path, lines) in files.iter().take(LISTED_FILES) {
                write!(label, "\\n{} ({lines})", path.display()).unwrap();
            }
            if files.len() > LISTED_FILES {
                write!(label, "\\n+{} more files", files.len() - LISTED_FILES).unwrap();
            }
            let fill = if 2 * chunk.lines > 3 * budget {
                OVER_BUDGET_COLOR
            } else {
                "white"
            };
            writeln!(out, "    c{i} [label=\"{label}\", fillcolor=\"{fill}\"];").unwrap();
        }
        out.push_str("  }\n");
    }

    let mut reach: Vec<BTreeSet<usize>> = Vec::with_capacity(chunks.len());
    for (i, chunk) in chunks.iter().enumerate() {
        let earlier: BTreeSet<usize> = (chunk.uses.keys().copied())
            .filter(|&d| chunks[d].step < chunk.step)
            .collect();
        for (&d, symbols) in &chunk.uses {
            let bridged = !earlier.contains(&d);
            if !bridged && earlier.iter().any(|&e| reach[e].contains(&d)) {
                continue;
            }
            let style = if bridged {
                format!(", style=dashed, color=\"{BRIDGED_COLOR}\"")
            } else {
                String::new()
            };
            let uses = symbols.len();
            writeln!(out, "  c{} -> c{} [label=\"{uses}\"{style}];", i + 1, d + 1).unwrap();
        }
        let reachable = earlier.iter().flat_map(|&e| reach[e].iter().copied());
        reach.push(earlier.iter().copied().chain(reachable).collect());
    }
    out.push_str("}\n");
    out
}
