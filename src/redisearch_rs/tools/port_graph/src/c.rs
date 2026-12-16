/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Scanning of C sources: the file-scope definitions of each file, the names
//! each one uses, and the headers each file includes.

use anyhow::{Context, Result};
use std::collections::BTreeSet;
use std::path::{Component, Path, PathBuf};
use tree_sitter::{Node, Parser};
use walkdir::WalkDir;

const EXTENSIONS: &[&str] = &["c", "h"];

pub struct CFile {
    pub path: PathBuf,
    /// The `#include` operands, `.` and `..` components dropped.
    pub includes: Vec<PathBuf>,
    pub definitions: Vec<Definition>,
}

/// A file-scope definition: a function, global variable, type or macro.
/// Prototypes and `extern` declarations define nothing, as the code they
/// announce is elsewhere.
pub struct Definition {
    /// The names it defines: several for a type, its tag, typedef names and
    /// enum constants.
    pub names: Vec<String>,
    pub is_static: bool,
    /// One-based line of its first token.
    pub line: usize,
    /// Lines of code, comments and blank lines left out.
    pub lines: usize,
    /// The identifiers it refers to, member names left out.
    pub uses: BTreeSet<String>,
}

/// Scans every C file under `roots`, except those under `excludes`.
pub fn scan(roots: &[PathBuf], excludes: &[PathBuf]) -> Result<Vec<CFile>> {
    let mut files = Vec::new();
    for root in roots {
        for entry in WalkDir::new(root)
            .sort_by_file_name()
            .into_iter()
            .filter_entry(|e| !excludes.iter().any(|x| e.path().starts_with(x)))
        {
            let path = entry?.into_path();
            if path.is_file()
                && path
                    .extension()
                    .is_some_and(|e| EXTENSIONS.iter().any(|x| e == *x))
            {
                let source =
                    std::fs::read(&path).with_context(|| format!("reading {}", path.display()))?;
                files.push(parse(path, &source)?);
            }
        }
    }
    Ok(files)
}

fn parse(path: PathBuf, source: &[u8]) -> Result<CFile> {
    let mut parser = Parser::new();
    parser.set_language(&tree_sitter_c::LANGUAGE.into())?;
    let tree = parser
        .parse(without_cplusplus(source), None)
        .context("tree-sitter parse cancelled")?;
    let mut file = CFile {
        path,
        includes: Vec::new(),
        definitions: Vec::new(),
    };
    collect(source, tree.root_node(), &mut file);
    Ok(file)
}

/// Collects the includes and file-scope definitions among `node`'s children.
fn collect(source: &[u8], node: Node, file: &mut CFile) {
    let mut cursor = node.walk();
    for child in node.named_children(&mut cursor) {
        match child.kind() {
            // Their content is still at file scope.
            "linkage_specification"
            | "declaration_list"
            | "preproc_if"
            | "preproc_ifdef"
            | "preproc_else"
            | "preproc_elif"
            | "preproc_elifdef" => collect(source, child, file),
            "preproc_include" => {
                if let Some(path) = child.child_by_field_name("path")
                    && matches!(path.kind(), "string_literal" | "system_lib_string")
                {
                    let target = text(source, path).trim_matches(['"', '<', '>']);
                    file.includes.push(
                        Path::new(target)
                            .components()
                            .filter(|c| matches!(c, Component::Normal(_)))
                            .collect(),
                    );
                }
            }
            _ => {
                let names = defined_names(source, child);
                if !names.is_empty() {
                    file.definitions.push(Definition {
                        names,
                        is_static: has_storage_class(source, child, "static"),
                        line: child.start_position().row + 1,
                        lines: code_lines(child),
                        uses: uses(source, child),
                    });
                }
            }
        }
    }
}

fn defined_names(source: &[u8], node: Node) -> Vec<String> {
    let mut names = Vec::new();
    let mut cursor = node.walk();
    let declarators = node.children_by_field_name("declarator", &mut cursor);
    match node.kind() {
        "function_definition" => {
            names.extend(declarators.filter_map(|d| declarator_name(source, d)))
        }
        "declaration" if !has_storage_class(source, node, "extern") => {
            names.extend(
                declarators
                    .filter(|&d| !declares_function(d))
                    .filter_map(|d| declarator_name(source, d)),
            );
            tagged_types(source, node, &mut names);
        }
        "type_definition"
            if node
                .child_by_field_name("type")
                .is_none_or(|t| !is_tagged(t) || t.child_by_field_name("body").is_some()) =>
        {
            names.extend(declarators.filter_map(|d| declarator_name(source, d)));
            tagged_types(source, node, &mut names);
        }
        _ if is_tagged(node) => tagged_types(source, node, &mut names),
        "preproc_def" | "preproc_function_def" if node.child_by_field_name("value").is_some() => {
            names.extend(node.child_by_field_name("name").map(|n| text(source, n)));
        }
        _ => {}
    }
    names.into_iter().map(str::to_owned).collect()
}

fn is_tagged(node: Node) -> bool {
    matches!(
        node.kind(),
        "struct_specifier" | "union_specifier" | "enum_specifier"
    )
}

/// Collects the tagged types `node` defines, at any depth, and the constants
/// of its enums. Only definitions count, not forward declarations.
fn tagged_types<'a>(source: &'a [u8], node: Node, names: &mut Vec<&'a str>) {
    walk(node, |node| {
        let name = node.child_by_field_name("name").map(|n| text(source, n));
        if is_tagged(node) && node.child_by_field_name("body").is_some()
            || node.kind() == "enumerator"
        {
            names.extend(name);
        }
        true
    });
}

fn uses(source: &[u8], node: Node) -> BTreeSet<String> {
    let mut used = BTreeSet::new();
    walk(node, |node| match node.kind() {
        "identifier" | "type_identifier" => {
            used.insert(text(source, node).to_owned());
            false
        }
        "preproc_arg" => {
            let body = text(source, node).replace("->", ".");
            used.extend(
                body.split(|c: char| !c.is_ascii_alphanumeric() && c != '_' && c != '.')
                    .filter_map(|word| word.split('.').next())
                    .filter(|w| w.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_'))
                    .map(str::to_owned),
            );
            false
        }
        // A macro's parameters, and the names of members, which would
        // match unrelated globals.
        "preproc_params" | "field_identifier" => false,
        _ => true,
    });
    used
}

/// `source` with the code only C++ compilers see blanked out, as C compilers
/// never define `__cplusplus`. Generated headers put such code in the middle
/// of declarations, as in `enum Code #ifdef __cplusplus : uint8_t #endif {`,
/// which tree-sitter cannot parse. Only conditionals on `__cplusplus` alone
/// count, and an `#elif` after a C++ branch becomes an `#if` of the C
/// branches left. Offsets and lines are kept, so that the tree still maps
/// onto `source`.
fn without_cplusplus(source: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(source.len());
    // For each open conditional, whether it is about `__cplusplus` and its
    // current branch only for C++.
    let mut open: Vec<Option<bool>> = Vec::new();
    for line in source.split_inclusive(|&b| b == b'\n') {
        let text = String::from_utf8_lossy(line);
        let directive = text.trim_start().strip_prefix('#').map(|d| {
            let d = d.split("//").next().unwrap_or_default().trim();
            d.split_once(char::is_whitespace)
                .map_or((d, ""), |(kind, condition)| (kind, condition.trim()))
        });
        let mut line = line.to_vec();
        let mut blank = open.contains(&Some(true));
        match directive {
            Some((kind @ ("if" | "ifdef" | "ifndef"), condition)) => {
                let cplusplus = match (kind, condition) {
                    ("ifdef", "__cplusplus")
                    | (
                        "if",
                        "__cplusplus"
                        | "defined(__cplusplus)"
                        | "defined(__cplusplus) || defined(c_plusplus)",
                    ) => Some(true),
                    ("ifndef", "__cplusplus") | ("if", "!defined(__cplusplus)") => Some(false),
                    _ => None,
                };
                blank |= cplusplus.is_some();
                open.push(cplusplus);
            }
            Some(("elif", _)) if open.last() == Some(&Some(true)) => {
                open.pop();
                blank = open.contains(&Some(true));
                open.push(None);
                if let Some(at) = line.windows(4).position(|w| w == b"elif") {
                    line[at..at + 4].copy_from_slice(b"if  ");
                }
            }
            Some(("else", _)) => {
                if let Some(Some(cplusplus_only)) = open.last_mut() {
                    *cplusplus_only = !*cplusplus_only;
                    blank = true;
                }
            }
            Some(("endif", _)) => blank |= open.pop().flatten().is_some(),
            _ => {}
        }
        out.extend(
            line.iter()
                .map(|&b| if blank && b != b'\n' { b' ' } else { b }),
        );
    }
    out
}

fn text<'a>(source: &'a [u8], node: Node) -> &'a str {
    std::str::from_utf8(&source[node.byte_range()]).unwrap_or("")
}

fn has_storage_class(source: &[u8], node: Node, class: &str) -> bool {
    let mut cursor = node.walk();
    node.children(&mut cursor)
        .any(|c| c.kind() == "storage_class_specifier" && text(source, c) == class)
}

/// The name a declarator declares, if it is a plain identifier.
fn declarator_name<'a>(source: &'a [u8], mut node: Node) -> Option<&'a str> {
    loop {
        match node.kind() {
            "identifier" | "type_identifier" | "primitive_type" => return Some(text(source, node)),
            "parenthesized_declarator" | "attributed_declarator" => node = node.named_child(0)?,
            _ => node = node.child_by_field_name("declarator")?,
        }
    }
}

/// Whether a declaration's declarator involves a function: a prototype, or a
/// pointer to a function.
fn declares_function(node: Node) -> bool {
    let mut found = false;
    walk(node, |node| {
        found |= node.kind() == "function_declarator";
        !found
    });
    found
}

/// Lines under `root` holding a token outside comments.
fn code_lines(root: Node) -> usize {
    let mut lines = BTreeSet::new();
    walk(root, |node| {
        if node.child_count() == 0 && node.kind() != "comment" {
            let (start, end) = (node.start_position(), node.end_position());
            // A token ending with a newline, such as a directive's, ends at
            // the start of the next line.
            let last = if end.column == 0 && end.row > start.row {
                end.row - 1
            } else {
                end.row
            };
            lines.extend(start.row..=last);
        }
        node.kind() != "comment"
    });
    lines.len()
}

/// Visits `root` and its descendants depth first, those of a node only if
/// `visit` returns true for it, without recursing so that deeply nested
/// expressions cannot overflow the stack.
fn walk(root: Node, mut visit: impl FnMut(Node<'_>) -> bool) {
    let mut cursor = root.walk();
    loop {
        if visit(cursor.node()) && cursor.goto_first_child() {
            continue;
        }
        while !cursor.goto_next_sibling() {
            if !cursor.goto_parent() {
                return;
            }
        }
    }
}

// Miri can't run the tree-sitter grammars, which are C code.
#[cfg(all(test, not(miri)))]
mod tests {
    use super::*;

    fn parse_str(source: &str) -> CFile {
        parse(PathBuf::from("x.c"), source.as_bytes()).unwrap()
    }

    #[test]
    fn defines_functions_globals_types_and_macros() {
        let source = r#"
#ifndef FOO_H__
#define FOO_H__
#ifdef __cplusplus
extern "C" {
#endif
struct Forward;
typedef struct Forward Forward;
typedef struct Spec { int (*cb)(int); } Spec;
typedef enum { Red, Green = 2 } Color;
enum Code { CODE_OK };
extern int GlobalCount;
int Spec_Load(const char *name, Spec *out);
static int helper(int x) { return x; }
int table[16];
#define MAX(a, b) ((a) > (b) ? (a) : (b))
#if defined(__cplusplus) && __cplusplus >= 201103L
#define ALIGNED(n) alignas(n)
#elif defined(__GNUC__)
#define ALIGNED(n) __attribute__((aligned(n)))
#endif
#ifdef __cplusplus
#define CPP_ONLY 1
#elif defined(_MSC_VER)
#define MSVC 1
#else
#define OTHER 1
#endif
#ifdef __cplusplus
}
#endif
#endif
"#;
        let names: Vec<_> = parse_str(source)
            .definitions
            .into_iter()
            .map(|d| d.names)
            .collect();
        assert_eq!(
            names,
            [
                vec!["Spec", "Spec"],
                vec!["Color", "Red", "Green"],
                vec!["Code", "CODE_OK"],
                vec!["helper"],
                vec!["table"],
                vec!["MAX"],
                vec!["ALIGNED"],
                vec!["ALIGNED"],
                vec!["MSVC"],
                vec!["OTHER"],
            ]
        );
    }

    #[test]
    fn records_static_lines_and_includes() {
        let file = parse_str(
            "#include \"../util/arr.h\"\n#include <stdio.h>\n\nstatic int f(void) {\n  // c\n  return 0;\n}\n",
        );
        assert_eq!(
            file.includes,
            [PathBuf::from("util/arr.h"), PathBuf::from("stdio.h")]
        );
        let [f] = file.definitions.as_slice() else {
            panic!("expected one definition");
        };
        assert!(f.is_static);
        assert_eq!((f.line, f.lines), (4, 3));
    }

    #[test]
    fn uses_skip_member_names() {
        let file = parse_str(
            "#define LEN(o) ((o).len + o->cap + Other)\nvoid f(Spec *s) { s->size = obj.len + Spec_Size(s); }",
        );
        let used: BTreeSet<&str> = file
            .definitions
            .iter()
            .flat_map(|d| d.uses.iter().map(String::as_str))
            .collect();
        assert!(
            ["Spec_Size", "Spec", "obj", "Other"]
                .iter()
                .all(|n| used.contains(n))
        );
        assert!(!["size", "len", "cap"].iter().any(|n| used.contains(n)));
    }
}
