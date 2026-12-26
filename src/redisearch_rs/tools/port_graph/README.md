# Port Graph

Splits C sources into chunks of related code small enough to port to another
language in one go, and orders them into steps of chunks that can be ported
in parallel.

## Usage

```bash
port_graph steps <PATH>... [OPTIONS]    # Markdown: each step, its chunks and their symbols
port_graph chunks <PATH>... [OPTIONS]   # Markdown: a section per chunk to brief its port
port_graph graph <PATH>... [OPTIONS]    # Graphviz DOT: the chunks, boxed by step
```

Each scans the `.c` and `.h` files under the paths and takes:

- `--exclude <PATH>` (repeatable): skip a directory or file, spelled as the
  scanned paths spell it.
- `--budget <LINES>`: the lines of code a chunk is kept within (500 by
  default), but for a symbol larger alone.
- `--json`: print each chunk with what its port involves as JSON instead, the
  data both Markdown outputs are made from.

A section of `chunks` lists, by file, the symbols to port, the symbols of
other chunks it uses (ported in an earlier step, or still C and reached
through FFI), and its own symbols other chunks use, which must stay reachable
from C. Render the graph with `port_graph graph … | dot -Tsvg -o steps.svg`.

A summary goes to stderr, to compare runs by: the number of chunks and steps,
and how many of the symbols chunks use of other chunks are reached through
FFI until the chunk defining them is ported. In this workspace, `cargo port-graph` runs
it from `src/redisearch_rs/`:

```bash
cargo port-graph steps ../../src --exclude ../../src/redisearch_rs --exclude ../../src/vecsim
```

Nothing needs to be built or preprocessed: files are parsed with tree-sitter.

## How chunks are made

1. **Symbols.** Every file-scope definition is a symbol: a function, a global
   variable, a type (with its tag, typedef names and enum constants), or a
   macro with a value. Prototypes, `extern` declarations and typedefs of
   undefined structs define nothing. A symbol weighs its lines of code, blank
   lines and comments left out.
2. **Uses.** A symbol uses every identifier in its code and macro bodies,
   member names left out. A name defined several times resolves to the most
   local definitions: those of the same file, then of the files it includes
   (matched by path suffix), then the non-`static` ones, then all of them.
3. **Chunks.** Symbols are linked by how related they are. Each use weighs one
   over the number of symbols using the same symbol, so that widely used ones
   barely pull, doubled when it is the only user (a private helper) and
   doubled again within a unit, a source file and its header. Consecutive
   definitions of a file are linked weakly too. Louvain's method then
   clusters the links by modularity, a cluster growing only while it fits the
   budget.
4. **Steps.** Chunks are placed one at a time, each the one the rest use the
   most more than it uses them (after the greedy heuristic of Eades, Lin and
   Smyth for minimum feedback arc sets), one step after the last placed chunk
   it uses. The chunks of a step can be ported
   in parallel; a chunk using one of its own step or of a later one reaches
   it through FFI meanwhile.

## Graph

One box per chunk, labelled with its number, its size and its three largest
files, boxed with the other chunks of its step. Each chunk points to the
chunks it uses, the edge labelled with the number of symbols it uses, dashed
and red when it crosses through FFI; edges to earlier steps implied by others
are left out. Chunks over 1.5 times the budget are red.

## Limitations

- Macros are not expanded and both branches of every `#if` are scanned, so
  code a macro generates is not seen. Code only C++ compilers see
  (`#ifdef __cplusplus`) is left out. C++ is not supported: exclude C++
  headers, whose function bodies would yield spurious definitions.
- Names are matched textually: a local variable named like a global symbol
  links to it, and so does a word in a string literal of a macro body.
- Calls through function pointers are seen only where the function's name is
  taken, as in `.next = Foo_Next`, which links the taker to it.
