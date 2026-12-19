/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Findings in a sanitizer's log.

use crate::system::Finding;

const ALLOCATORS: [&str; 3] = ["alloc", "strdup", "strndup"];

/// The failures a log reports: the first line that reports one, as an
/// AddressSanitizer error or by `failure`, since reporting a failure can
/// cause others, and each leak.
pub fn findings(log: &str, failure: impl Fn(&str) -> Option<Finding>) -> Vec<Finding> {
    let first = log
        .lines()
        .find_map(|line| error(line).or_else(|| failure(line)));
    first.into_iter().chain(leaks(log)).collect()
}

/// The finding a line with an AddressSanitizer error summary reports.
/// `heap-use-after-free /src/spec.c:123:7 in IndexSpec_Free` becomes
/// `asan:heap-use-after-free:IndexSpec_Free:spec.c:123`. Without debug
/// information the location is a binary and an offset that changes with
/// every build, so only the binary's name is kept.
fn error(line: &str) -> Option<Finding> {
    let summary = line.split("SUMMARY: AddressSanitizer: ").nth(1)?;
    if summary.contains(" leaked in ") {
        return None;
    }
    let mut words = summary.split_whitespace();
    let bug = words.next().unwrap_or_default();
    let location = words.next().unwrap_or_default();
    let location = match location.strip_prefix('(') {
        Some(binary) => basename(binary.split(':').next().unwrap_or_default()).to_owned(),
        None => basename(location)
            .split(':')
            .take(2)
            .collect::<Vec<_>>()
            .join(":"),
    };
    let key = match summary.split_once(" in ") {
        Some((_, function)) => {
            let function = function.split("+0x").next().unwrap_or(function);
            format!("{bug}:{function}:{location}")
        }
        None => format!("{bug}:{location}"),
    };
    Some(Finding { kind: "asan", key })
}

/// A finding per direct leak. An indirect leak is memory only its direct
/// leak's block points to, so it shares that leak's cause and gets no finding
/// of its own.
fn leaks(log: &str) -> Vec<Finding> {
    let mut found: Vec<Finding> = log
        .split("Direct leak of ")
        .skip(1)
        .filter_map(|report| {
            let frames = report
                .lines()
                .skip(1)
                .take_while(|line| !line.trim().is_empty());
            Some(Finding {
                kind: "leak",
                key: owner(frames)?,
            })
        })
        .collect();
    // Several blocks leaked by one cause are one finding.
    found.sort();
    found.dedup();
    found
}

/// What a leak's allocation stack, innermost frame first, blames: the first
/// function outside an allocator.
///
/// A frame without a symbol comes from a library that ships without them,
/// which in practice is the platform's own. When the allocation was made by
/// such a library rather than requested from it, the function that happened to
/// call into it (`qsort`, `zfree`) says nothing about the cause, so the
/// library is blamed instead: every leak of its internal state is one finding,
/// and its name is what a `leak:` suppression matches.
fn owner<'a>(frames: impl Iterator<Item = &'a str>) -> Option<String> {
    let mut library = None;
    for frame in frames {
        match frame.split_once(" in ") {
            Some((_, symbol)) => {
                let function = symbol.split_whitespace().next()?;
                let function = function.split("+0x").next().unwrap_or(function);
                if ALLOCATORS.iter().any(|a| function.contains(a)) {
                    continue;
                }
                return Some(library.unwrap_or(function).to_owned());
            }
            None => library = module(frame).or(library),
        }
    }
    library.map(str::to_owned)
}

/// The library an unsymbolized frame, `#1 0x18 (/usr/lib/libdyld.dylib:arm64e+0x1df58)`,
/// is in.
fn module(frame: &str) -> Option<&str> {
    let (_, location) = frame.rsplit_once('(')?;
    let (path, _offset) = location.rsplit_once("+0x")?;
    // macOS names the architecture between the path and the offset.
    let name = basename(path);
    let name = name.split_once(':').map_or(name, |(name, _arch)| name);
    Some(name).filter(|name| !name.is_empty())
}

pub fn basename(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys(log: &str) -> Vec<String> {
        leaks(log).into_iter().map(|finding| finding.key).collect()
    }

    #[test]
    fn indirect_leaks_belong_to_their_direct_leak() {
        let log = "\
Direct leak of 64 byte(s) in 1 object(s) allocated from:
    #0 0x1018a50f8 in calloc (/opt/llvm/libclang_rt.asan_osx_dynamic.dylib:arm64+0x550f8)
    #1 0x10089ce0c in zcalloc_usable (/bin/redis-server:arm64+0x1000bce0c)
    #2 0x10eaa8cc4 in rm_calloc (/bin/redisearch.so:arm64+0x254cc4)
    #3 0x10eaa8d44 in DocTable_Put (/bin/redisearch.so:arm64+0x254d44)

Indirect leak of 32 byte(s) in 1 object(s) allocated from:
    #0 0x1018a50f8 in calloc (/opt/llvm/libclang_rt.asan_osx_dynamic.dylib:arm64+0x550f8)
    #1 0x10eaa8cc4 in rm_calloc (/bin/redisearch.so:arm64+0x254cc4)
    #2 0x10eaa8d44 in NewByteOffsets (/bin/redisearch.so:arm64+0x254d44)

SUMMARY: AddressSanitizer: 96 byte(s) leaked in 2 allocation(s).
";
        assert_eq!(keys(log), ["DocTable_Put"]);
    }

    #[test]
    fn a_platform_library_owns_its_internal_allocations() {
        let log = "\
Direct leak of 24 byte(s) in 1 object(s) allocated from:
    #0 0x1018a4e24 in malloc (/opt/llvm/libclang_rt.asan_osx_dynamic.dylib:arm64+0x54e24)
    #1 0x188f1e6a4  (/usr/lib/system/libsystem_malloc.dylib:arm64e+0x1e6a4)
    #2 0x188d6af58  (/usr/lib/system/libdyld.dylib:arm64e+0x1df58)
    #3 0x188d6a3ec  (/usr/lib/system/libdyld.dylib:arm64e+0x1d3ec)
    #4 0x10089d000 in zfree (/bin/redis-server:arm64+0x1000bd000)

Direct leak of 16 byte(s) in 1 object(s) allocated from:
    #0 0x1018a50f8 in calloc (/opt/llvm/libclang_rt.asan_osx_dynamic.dylib:arm64+0x550f8)
    #1 0x188f1e738  (/usr/lib/system/libsystem_malloc.dylib:arm64e+0x1e738)
    #2 0x188d6af80  (/usr/lib/system/libdyld.dylib:arm64e+0x1df80)
    #3 0x10189ad44 in qsort (/opt/llvm/libclang_rt.asan_osx_dynamic.dylib:arm64+0x4ad44)

Direct leak of 80 byte(s) in 1 object(s) allocated from:
    #0 0x1018a4e24 in malloc (/opt/llvm/libclang_rt.asan_osx_dynamic.dylib:arm64+0x54e24)
    #1 0x188f1e6a4  (/usr/lib/system/libsystem_malloc.dylib:arm64e+0x1e6a4)
    #2 0x188e0fe7c  (/usr/lib/system/libsystem_c.dylib:arm64e+0xfe7c)
    #3 0x10189b000 in vsnprintf (/opt/llvm/libclang_rt.asan_osx_dynamic.dylib:arm64+0x4b000)
";
        assert_eq!(keys(log), ["libdyld.dylib", "libsystem_c.dylib"]);
    }

    #[test]
    fn a_symbol_with_spaces_keeps_its_generic_arguments() {
        let log = "\
Direct leak of 80 byte(s) in 1 object(s) allocated from:
    #0 0x1018a4e24 in malloc (/opt/llvm/libclang_rt.asan_osx_dynamic.dylib:arm64+0x54e24)
    #1 0x10089ce0c in zmalloc_usable (/bin/redis-server:arm64+0x1000bce0c)
    #2 0x10eaa8cc4 in <thin_vec::ThinVec<value::SharedValue>>::reserve (/bin/redisearch.so:arm64+0x254cc4)
";
        assert_eq!(
            keys(log),
            ["<thin_vec::ThinVec<value::SharedValue>>::reserve"]
        );
    }
}
