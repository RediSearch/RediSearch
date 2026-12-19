/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Splits C sources into chunks of related code small enough to port in one
//! go, and orders them into steps of chunks that can be ported in parallel.

mod c;
mod chunk;
mod dot;

use anyhow::Result;
use chunk::{Chunk, Graph};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Write as _;
use std::path::{Path, PathBuf};

#[derive(clap::Parser)]
#[command(about)]
struct Cli {
    output: Output,
    /// Directories or files to scan for `.c` and `.h` files.
    #[arg(required = true)]
    paths: Vec<PathBuf>,
    /// Skip this directory or file, given as the scanned paths spell it.
    /// Repeatable.
    #[arg(long, value_name = "PATH")]
    exclude: Vec<PathBuf>,
    /// Lines of code a chunk is kept within, but for symbols larger alone.
    #[arg(long, default_value_t = 500)]
    budget: usize,
    /// Print each chunk with what its port involves as JSON instead.
    #[arg(long)]
    json: bool,
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum Output {
    /// The steps, each with its chunks and their symbols, as Markdown.
    Steps,
    /// Each chunk with what its port involves, as Markdown: its symbols,
    /// those of other chunks it uses, and its own that other chunks use.
    Chunks,
    /// The graph of chunks, boxed by step, as Graphviz DOT.
    Graph,
}

fn main() -> Result<()> {
    let cli = <Cli as clap::Parser>::parse();
    let files = c::scan(&cli.paths, &cli.exclude)?;
    let graph = Graph::new(&files);
    let chunks = graph.chunks(cli.budget);
    let (mut crossing, mut bridged) = (0, 0);
    for chunk in &chunks {
        for (&d, symbols) in &chunk.uses {
            crossing += symbols.len();
            if chunks[d].step >= chunk.step {
                bridged += symbols.len();
            }
        }
    }
    eprintln!(
        "{} chunks in {} steps, {bridged} of {crossing} uses between chunks through FFI until ported",
        chunks.len(),
        chunks.last().map_or(0, |c| c.step + 1),
    );

    let mut out = String::new();
    match cli.output {
        _ if cli.json => {
            let items = chunks.iter().enumerate().map(|(i, chunk)| {
                let mut item =
                    json!({ "chunk": i + 1, "step": chunk.step + 1, "lines": chunk.lines });
                for (key, _, symbols) in sections(&chunks, chunk) {
                    item[key] = symbols_json(&graph, &symbols);
                }
                item
            });
            out = serde_json::to_string_pretty(&Value::from_iter(items))? + "\n";
        }
        Output::Steps => {
            let mut i = 0;
            for (n, step) in (1..).zip(chunks.chunk_by(|a, b| a.step == b.step)) {
                let lines: usize = step.iter().map(|c| c.lines).sum();
                writeln!(
                    out,
                    "{n}. **Step {n}**: {} chunks, {lines} lines",
                    step.len()
                )?;
                for chunk in step {
                    i += 1;
                    writeln!(out, "   - **Chunk {i}**, {} lines:", chunk.lines)?;
                    for (path, names) in by_file(&graph, &chunk.symbols) {
                        writeln!(out, "     - `{}`: {names}", path.display())?;
                    }
                }
            }
        }
        Output::Chunks => {
            for (i, chunk) in chunks.iter().enumerate() {
                let (n, step) = (i + 1, chunk.step + 1);
                writeln!(out, "## Chunk {n} (step {step}, {} lines)\n", chunk.lines)?;
                for (_, title, symbols) in sections(&chunks, chunk) {
                    if !symbols.is_empty() {
                        writeln!(out, "{title}:\n")?;
                        for (path, names) in by_file(&graph, &symbols) {
                            writeln!(out, "- `{}`: {names}", path.display())?;
                        }
                        writeln!(out)?;
                    }
                }
            }
        }
        Output::Graph => out = dot::dot(&graph, &chunks, cli.budget),
    }
    match std::io::stdout().write_all(out.as_bytes()) {
        Err(e) if e.kind() == std::io::ErrorKind::BrokenPipe => Ok(()),
        result => Ok(result?),
    }
}

/// What porting `chunk` involves, by JSON key and Markdown title: its
/// symbols, those of other chunks it uses split by whether they are ported
/// before it, and its own that other chunks use.
fn sections(chunks: &[Chunk], chunk: &Chunk) -> [(&'static str, &'static str, Vec<usize>); 4] {
    let uses = |ported: bool| {
        (chunk.uses.iter())
            .filter(|&(&d, _)| (chunks[d].step < chunk.step) == ported)
            .flat_map(|(_, symbols)| symbols.iter().copied())
            .collect()
    };
    [
        ("symbols", "Port", chunk.symbols.clone()),
        ("uses_ported", "Uses, ported in an earlier step", uses(true)),
        ("uses_unported", "Uses, still C", uses(false)),
        (
            "used_elsewhere",
            "Used by other chunks",
            chunk.used.iter().copied().collect(),
        ),
    ]
}

/// The names of `symbols` by file, in source order.
fn by_file<'a>(graph: &Graph<'a>, symbols: &[usize]) -> BTreeMap<&'a Path, String> {
    let mut files: BTreeMap<&Path, Vec<_>> = BTreeMap::new();
    for &s in symbols {
        let (file, definition) = graph.symbols[s];
        files.entry(&file.path).or_default().push(definition);
    }
    (files.into_iter())
        .map(|(path, mut definitions)| {
            definitions.sort_by_key(|d| d.line);
            let names: Vec<_> = definitions
                .iter()
                .map(|d| format!("`{}`", d.names[0]))
                .collect();
            (path, names.join(", "))
        })
        .collect()
}

fn symbols_json(graph: &Graph, symbols: &[usize]) -> Value {
    (symbols.iter())
        .map(|&s| {
            let (file, definition) = graph.symbols[s];
            json!({
                "file": file.path,
                "line": definition.line,
                "names": definition.names,
                "lines": definition.lines,
            })
        })
        .collect()
}
