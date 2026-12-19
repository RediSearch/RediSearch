/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! The symbol graph, and its partition into chunks to port one at a time.

use crate::c::{CFile, Definition};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ptr;

/// How much more a use of a symbol nothing else uses links the two.
const HELPER_WEIGHT: f64 = 2.0;
/// How much more a use within a unit links the two.
const UNIT_WEIGHT: f64 = 2.0;
/// How much consecutive definitions of a file are linked.
const NEIGHBOUR_WEIGHT: f64 = 0.25;
/// Passes of [`local_moves`] after which it stops even if nodes still move.
const MAX_PASSES: usize = 32;

pub struct Graph<'a> {
    /// Every definition, with its file.
    pub symbols: Vec<(&'a CFile, &'a Definition)>,
    /// For each symbol, the indices of the symbols it uses.
    pub edges: Vec<Vec<usize>>,
}

#[derive(Default)]
pub struct Chunk {
    /// Indices into [`Graph::symbols`].
    pub symbols: Vec<usize>,
    pub lines: usize,
    /// When it can be ported, from 0, see [`Graph::chunks`].
    pub step: usize,
    /// The symbols of other chunks it uses, by chunk.
    pub uses: BTreeMap<usize, BTreeSet<usize>>,
    /// Its symbols other chunks use.
    pub used: BTreeSet<usize>,
}

impl<'a> Graph<'a> {
    /// Links each use to the definitions of its name, taking the most local
    /// ones: those of the same file, then of the files it includes, then the
    /// non-`static` ones, then any.
    pub fn new(files: &'a [CFile]) -> Self {
        let symbols: Vec<_> = files
            .iter()
            .flat_map(|file| file.definitions.iter().map(move |d| (file, d)))
            .collect();
        let mut by_name: HashMap<&str, Vec<usize>> = HashMap::new();
        for (i, (_, definition)) in symbols.iter().enumerate() {
            for name in &definition.names {
                by_name.entry(name).or_default().push(i);
            }
        }
        let edges = symbols
            .iter()
            .enumerate()
            .map(|(i, &(file, definition))| {
                let levels: [&dyn Fn(usize) -> bool; 4] = [
                    &|c| ptr::eq(symbols[c].0, file),
                    &|c| file.includes.iter().any(|i| symbols[c].0.path.ends_with(i)),
                    &|c| !symbols[c].1.is_static,
                    &|_| true,
                ];
                let mut used = BTreeSet::new();
                for candidates in definition.uses.iter().filter_map(|n| by_name.get(&**n)) {
                    if let Some(level) = levels.iter().find(|l| candidates.iter().any(|&c| l(c))) {
                        used.extend(candidates.iter().copied().filter(|&c| level(c)));
                    }
                }
                used.remove(&i);
                used.into_iter().collect()
            })
            .collect();
        Self { symbols, edges }
    }

    /// Splits the symbols into chunks of related ones, see [`Graph::cluster`],
    /// then orders them into steps, sorted by step. Chunks are placed one at
    /// a time, each the one used the most more than it uses among the rest,
    /// in the manner of Eades, Lin and Smyth's heuristic for minimum feedback
    /// arc sets, one step after the last placed chunk it uses. Chunks of a
    /// step can be ported in parallel; a chunk using one of its own step or
    /// of a later one reaches it through FFI meanwhile.
    pub fn chunks(&self, budget: usize) -> Vec<Chunk> {
        let mut chunks = self.cluster(budget);
        self.link(&mut chunks);
        let mut uses_left: Vec<usize> = chunks
            .iter()
            .map(|c| c.uses.values().map(BTreeSet::len).sum())
            .collect();
        let mut used_left = vec![0; chunks.len()];
        for chunk in &chunks {
            for (&d, symbols) in &chunk.uses {
                used_left[d] += symbols.len();
            }
        }
        let mut placed = vec![false; chunks.len()];
        for _ in 0..chunks.len() {
            let c = (0..chunks.len())
                .filter(|&c| !placed[c])
                .max_by(|&a, &b| (used_left[a] + uses_left[b]).cmp(&(used_left[b] + uses_left[a])))
                .expect("a chunk is left");
            placed[c] = true;
            chunks[c].step = (chunks[c].uses.keys())
                .filter(|&&d| placed[d])
                .map(|&d| chunks[d].step + 1)
                .max()
                .unwrap_or(0);
            for (&d, symbols) in &chunks[c].uses {
                used_left[d] -= symbols.len();
            }
            for (user, chunk) in chunks.iter().enumerate() {
                uses_left[user] -= chunk.uses.get(&c).map_or(0, BTreeSet::len);
            }
        }
        chunks.sort_by_key(|chunk| chunk.step);
        self.link(&mut chunks);
        chunks
    }

    /// Fills in [`Chunk::uses`] and [`Chunk::used`].
    fn link(&self, chunks: &mut [Chunk]) {
        let mut chunk_of = vec![0; self.symbols.len()];
        for (c, chunk) in chunks.iter_mut().enumerate() {
            chunk.uses.clear();
            chunk.used.clear();
            for &s in &chunk.symbols {
                chunk_of[s] = c;
            }
        }
        for (s, edges) in self.edges.iter().enumerate() {
            for &t in edges {
                if chunk_of[s] != chunk_of[t] {
                    chunks[chunk_of[s]]
                        .uses
                        .entry(chunk_of[t])
                        .or_default()
                        .insert(t);
                    chunks[chunk_of[t]].used.insert(t);
                }
            }
        }
    }

    /// How related each pair of symbols is: each use weighs one over the
    /// number of symbols using the same one, times [`HELPER_WEIGHT`] when it
    /// is the only one and [`UNIT_WEIGHT`] when both are in the same unit, a
    /// source file and its header; consecutive definitions of a file add
    /// [`NEIGHBOUR_WEIGHT`].
    fn links(&self) -> BTreeMap<(usize, usize), f64> {
        let mut users = vec![0.0; self.symbols.len()];
        for &t in self.edges.iter().flatten() {
            users[t] += 1.0;
        }
        let unit = |s: usize| self.symbols[s].0.path.with_extension("");
        let mut links = BTreeMap::new();
        let mut link = |a: usize, b: usize, weight: f64| {
            *links.entry((a.min(b), a.max(b))).or_default() += weight;
        };
        for (s, edges) in self.edges.iter().enumerate() {
            for &t in edges {
                let helper = if users[t] == 1.0 { HELPER_WEIGHT } else { 1.0 };
                let same_unit = if unit(s) == unit(t) { UNIT_WEIGHT } else { 1.0 };
                link(s, t, helper * same_unit / users[t]);
            }
        }
        for s in 1..self.symbols.len() {
            if ptr::eq(self.symbols[s - 1].0, self.symbols[s].0) {
                link(s - 1, s, NEIGHBOUR_WEIGHT);
            }
        }
        links
    }

    /// Clusters [`Graph::links`] by modularity with Louvain's method: symbols
    /// move to the neighbouring cluster raising modularity the most while it
    /// fits in `budget` lines, then clusters collapse into single nodes and
    /// the moves repeat, until nothing moves.
    fn cluster(&self, budget: usize) -> Vec<Chunk> {
        let n = self.symbols.len();
        let mut adjacency = vec![Vec::new(); n];
        for ((a, b), weight) in self.links() {
            adjacency[a].push((b, weight));
            adjacency[b].push((a, weight));
        }
        let mut sizes: Vec<usize> = self.symbols.iter().map(|(_, d)| d.lines).collect();
        let mut node_of: Vec<usize> = (0..n).collect();
        loop {
            let community = local_moves(&adjacency, &sizes, budget);
            if community.iter().enumerate().all(|(i, &c)| i == c) {
                break;
            }
            let mut merged = vec![BTreeMap::new(); n];
            let mut merged_sizes = vec![0; n];
            for (i, neighbours) in adjacency.iter().enumerate() {
                merged_sizes[community[i]] += sizes[i];
                for &(j, weight) in neighbours {
                    *merged[community[i]].entry(community[j]).or_default() += weight;
                }
            }
            adjacency = merged
                .into_iter()
                .map(|m| m.into_iter().collect())
                .collect();
            sizes = merged_sizes;
            for node in &mut node_of {
                *node = community[*node];
            }
        }
        let mut chunks: BTreeMap<usize, Chunk> = BTreeMap::new();
        for (s, &node) in node_of.iter().enumerate() {
            let chunk = chunks.entry(node).or_default();
            chunk.symbols.push(s);
            chunk.lines += self.symbols[s].1.lines;
        }
        chunks.into_values().collect()
    }
}

/// One level of Louvain's method: the community of each node once moving no
/// node to a neighbouring community fitting `budget` raises modularity.
/// `adjacency` lists each edge from both ends.
fn local_moves(adjacency: &[Vec<(usize, f64)>], sizes: &[usize], budget: usize) -> Vec<usize> {
    let degree: Vec<f64> = adjacency
        .iter()
        .map(|n| n.iter().map(|&(_, w)| w).sum())
        .collect();
    let two_m: f64 = degree.iter().sum();
    let mut community: Vec<usize> = (0..adjacency.len()).collect();
    let mut community_degree = degree.clone();
    let mut community_size = sizes.to_vec();
    let mut to_community = vec![0.0; adjacency.len()];
    let mut touched = Vec::new();
    for _ in 0..MAX_PASSES {
        let mut moved = false;
        for i in 0..adjacency.len() {
            let current = community[i];
            touched.push(current);
            for &(j, weight) in &adjacency[i] {
                if j != i {
                    if to_community[community[j]] == 0.0 {
                        touched.push(community[j]);
                    }
                    to_community[community[j]] += weight;
                }
            }
            community_degree[current] -= degree[i];
            community_size[current] -= sizes[i];
            let gain = |c: usize| to_community[c] - degree[i] * community_degree[c] / two_m;
            let mut best = current;
            for &c in &touched {
                if community_size[c] + sizes[i] <= budget && gain(c) > gain(best) {
                    best = c;
                }
            }
            community_degree[best] += degree[i];
            community_size[best] += sizes[i];
            community[i] = best;
            moved |= best != current;
            for c in touched.drain(..) {
                to_community[c] = 0.0;
            }
        }
        if !moved {
            break;
        }
    }
    community
}

// Miri can't run the tree-sitter grammars, which are C code.
#[cfg(all(test, not(miri)))]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn file(path: &str, includes: &[&str], definitions: &[(&str, bool, &[&str])]) -> CFile {
        CFile {
            path: PathBuf::from(path),
            includes: includes.iter().map(PathBuf::from).collect(),
            definitions: definitions
                .iter()
                .map(|&(name, is_static, uses)| Definition {
                    names: vec![name.to_owned()],
                    is_static,
                    line: 1,
                    lines: 10,
                    uses: uses.iter().map(|&u| u.to_owned()).collect(),
                })
                .collect(),
        }
    }

    #[test]
    fn uses_resolve_to_the_most_local_definition() {
        let files = [
            file(
                "src/a.c",
                &["b.h"],
                &[("main", false, &["helper", "inl", "api"])],
            ),
            file("src/b.h", &[], &[("inl", true, &[])]),
            file(
                "src/b.c",
                &[],
                &[("helper", true, &[]), ("api", false, &[])],
            ),
            file("src/c.c", &[], &[("helper", true, &[]), ("inl", true, &[])]),
            file("src/d.c", &[], &[("api", true, &[])]),
        ];
        let graph = Graph::new(&files);
        let used: Vec<_> = graph.edges[0]
            .iter()
            .map(|&s| graph.symbols[s].0.path.to_str().unwrap())
            .collect();
        assert_eq!(used, ["src/b.h", "src/b.c", "src/b.c", "src/c.c"]);
    }

    #[test]
    fn clusters_keep_related_symbols_apart_from_others() {
        let files = [
            file(
                "a.c",
                &[],
                &[
                    ("a_main", false, &["a_one", "a_two"]),
                    ("a_one", true, &["a_two"]),
                    ("a_two", true, &[]),
                ],
            ),
            file(
                "b.c",
                &[],
                &[
                    ("b_main", false, &["b_one", "util", "a_main"]),
                    ("b_one", true, &[]),
                ],
            ),
            file("util.c", &[], &[("util", false, &[])]),
        ];
        let graph = Graph::new(&files);
        let chunks = graph.chunks(40);
        let chunk_of = |name: &str| {
            chunks
                .iter()
                .position(|c| {
                    c.symbols
                        .iter()
                        .any(|&s| graph.symbols[s].1.names[0] == name)
                })
                .unwrap()
        };
        assert_eq!(chunk_of("a_one"), chunk_of("a_main"));
        assert_eq!(chunk_of("a_two"), chunk_of("a_main"));
        assert_eq!(chunk_of("b_one"), chunk_of("b_main"));
        assert_ne!(chunk_of("a_main"), chunk_of("b_main"));
        assert!(chunks[chunk_of("a_main")].step < chunks[chunk_of("b_main")].step);
    }
}
