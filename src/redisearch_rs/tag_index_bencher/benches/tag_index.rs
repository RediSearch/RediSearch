/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! In-memory TAG microbenchmarks against the production C bundle.

extern crate redisearch_rs;

use std::{
    ffi::{CStr, c_char},
    hint::black_box,
    mem::zeroed,
    ptr::{NonNull, null_mut},
};

use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use ffi::{
    DocumentField__bindgen_ty_1__bindgen_ty_1 as Scalar,
    DocumentField__bindgen_ty_1__bindgen_ty_4 as Array, FieldVarType_FLD_VAR_T_ARRAY as ARRAY,
    FieldVarType_FLD_VAR_T_CSTR as CSTR, FieldVarType_FLD_VAR_T_RMS as RMS, TagIndex_Commit,
    TagIndex_OpenReader,
};
use redis_mock::string::{create_string, free_string};
use rqe_iterators::RQEIterator;
use rqe_iterators_test_utils::MockContext;
use tag_index::{Case, InMemoryMode, Repeats, Split, Tag, TagIndex, TrieLookup, preprocess};

redis_mock::mock_or_stub_missing_redis_c_symbols!();

fn pair<T: PartialEq + std::fmt::Debug>(
    c: &mut Criterion,
    name: &str,
    run_c: impl Fn() -> T,
    run_rust: impl Fn() -> T,
) {
    assert_eq!(run_c(), run_rust());
    let mut group = c.benchmark_group(name);
    group.bench_function("c", |b| b.iter(&run_c));
    group.bench_function("rust", |b| b.iter(&run_rust));
}

fn preprocessing(c: &mut Criterion) {
    redis_mock::init_redis_module_mock();
    let list = c" Blue,green,BLUE,";
    let cases: [(_, _, &[_], _); 5] = [
        ("hash_scalar", RMS, &[c"Blue"], b','),
        ("hash_list", RMS, &[list], b','),
        ("json_scalar", CSTR, &[list], 0),
        ("json_array", ARRAY, &[c"Blue", c"green,BLUE", c""], 0),
        ("json_array_split", ARRAY, &[c" Blue;green", c"BLUE;"], b';'),
    ];

    for (name, input, values, separator) in cases {
        let bytes: Vec<_> = values.iter().map(|value| value.to_bytes()).collect();
        let mut pointers: Vec<_> = values.iter().map(|v| v.as_ptr().cast_mut()).collect();
        let text = (input == RMS).then(|| create_string(values[0].to_str().unwrap()));
        // SAFETY: these C structs allow zero initialization; fill the fields read by preprocessing.
        let (mut spec, mut field): (ffi::FieldSpec, ffi::DocumentField) = unsafe { zeroed() };
        spec.set_options(ffi::FieldSpecOptions_FieldSpec_IndexEmpty);
        spec.__bindgen_anon_1.tagOpts.tagSep = separator as c_char;
        field.unionType = input;
        let data = &mut field.__bindgen_anon_1;
        match input {
            RMS => data.text = text.unwrap().cast(),
            CSTR => {
                data.__bindgen_anon_1 = Scalar {
                    strval: pointers[0],
                    strlen: bytes[0].len(),
                }
            }
            ARRAY => {
                data.__bindgen_anon_4 = Array {
                    multiVal: pointers.as_mut_ptr(),
                    arrayLen: pointers.len(),
                }
            }
            _ => unreachable!(),
        }

        let run_c = || {
            // SAFETY: zero is valid for this C output struct's scalars and pointers.
            let mut out = unsafe { zeroed::<ffi::FieldIndexerData>() };
            // SAFETY: the active input arm and its backing storage are live.
            unsafe { ffi::TagIndex_Preprocess(black_box(&spec), black_box(&field), &mut out) };
            let tags = out.__bindgen_anon_1.tags;
            // SAFETY: preprocessing returns an owned C array with a valid header.
            let len = unsafe { ffi::array_len_func(tags.cast()) } as usize;
            // SAFETY: all `len` array slots are initialized; their storage stays live in this loop.
            for &tag in unsafe { std::slice::from_raw_parts(tags, len) } {
                redis_mock::allocator::free_shim(tag.cast());
            }
            // SAFETY: the array is owned here and the slice borrow has ended.
            unsafe { ffi::array_free(tags.cast()) };
            len
        };
        let run_rust = || {
            let split = match separator {
                0 => Split::Whole,
                sep => Split::IncludingEmpty(sep),
            };
            let tags =
                preprocess(Some(black_box(&bytes)), split, Case::Fold, Repeats::Keep).unwrap();
            black_box(&tags).len()
        };

        pair(c, &format!("tag/preprocess/{name}"), run_c, run_rust);

        if let Some(text) = text {
            // SAFETY: the hash input was allocated by the mock and all C calls have finished.
            unsafe { free_string(text) };
        }
    }
}

struct CIndex(*mut ffi::TagIndex);

impl CIndex {
    fn new(suffix: bool) -> Self {
        // SAFETY: null storage selects an in-memory index.
        Self(unsafe { ffi::NewTagIndex(null_mut(), 0, suffix) })
    }

    fn write(&mut self, values: [&CStr; VALUES.len()]) -> u64 {
        let mut values = values.map(CStr::as_ptr);
        // SAFETY: the C stats type accepts zero initialization.
        let mut stats: ffi::IndexStats = unsafe { zeroed() };
        let mut context = ffi::TagIndexIndexCtx {
            batch: null_mut(),
            values: values.as_mut_ptr(),
            n: values.len(),
            docId: 0,
            hasFieldExpiration: false,
            stats: &mut stats,
        };
        for doc in 1..=DOCS {
            context.docId = doc;
            // SAFETY: `values` points to live C strings; the memory path needs no context.
            unsafe { ffi::TagIndex_Index(null_mut(), self.0, &context) };
        }
        stats.numRecords as u64
    }
}

impl Drop for CIndex {
    fn drop(&mut self) {
        // SAFETY: this wrapper owns the index and all readers are already gone.
        unsafe { ffi::TagIndex_Free(self.0) };
    }
}

const VALUES: [&CStr; 4] = [c"red-apple", c"green-apple", c"blue-berry", c"black-berry"];
const DOCS: ffi::t_docId = 256;

fn write_rust(index: &mut TagIndex<InMemoryMode>, tags: &[Tag<'_>]) -> u64 {
    (1..=DOCS)
        .map(|doc| index.index(tags, doc, false).num_records as u64)
        .sum()
}

fn indexing(c: &mut Criterion) {
    let duplicates = [VALUES[0], VALUES[1], VALUES[0], VALUES[1]];
    for (name, values, suffix) in [
        ("write/distinct", VALUES, false),
        ("write/duplicates", duplicates, false),
        ("suffix/register", VALUES, true),
    ] {
        let mut c_values = values.map(CStr::as_ptr);
        let tags = values.map(|value| Tag::new(value.to_bytes()).unwrap());
        let mut group = c.benchmark_group(format!("tag/{name}"));
        group.bench_function("c", |b| {
            b.iter_batched_ref(
                || CIndex::new(suffix),
                |index| {
                    if suffix {
                        let n = c_values.len();
                        // SAFETY: the index and strings are live; memory commits ignore stats.
                        unsafe { TagIndex_Commit(index.0, c_values.as_mut_ptr(), n, null_mut()) };
                    } else {
                        black_box(index.write(values));
                    }
                },
                BatchSize::LargeInput,
            );
        });
        group.bench_function("rust", |b| {
            b.iter_batched_ref(
                || TagIndex::<InMemoryMode>::new(suffix),
                |index| {
                    if suffix {
                        index.commit(&tags);
                    } else {
                        black_box(write_rust(index, &tags));
                    }
                },
                BatchSize::LargeInput,
            );
        });
    }
}

/// Count matching documents without calling the reader in an open-only case.
fn count_docs(scan: bool, mut read: impl FnMut() -> bool) -> i32 {
    std::iter::from_fn(|| (scan && read()).then_some(1)).sum()
}

fn readers(c: &mut Criterion) {
    let mock = MockContext::new(DOCS, DOCS as usize);
    let mut c_index = CIndex::new(false);
    let mut rust_index = TagIndex::<InMemoryMode>::new(false);
    let tags = VALUES.map(|value| Tag::new(value.to_bytes()).unwrap());
    assert_eq!(c_index.write(VALUES), write_rust(&mut rust_index, &tags));
    let rust_ptr = NonNull::new(&raw mut rust_index).unwrap();

    for (name, key, scan) in [
        ("open_hit", VALUES[0], false),
        ("open_miss", c"missing", false),
        ("scan", VALUES[0], true),
    ] {
        let tag = Tag::new(key.to_bytes()).unwrap();
        let run_c = || {
            let sctx = mock.sctx().as_ptr();
            let tag = black_box(key.as_ptr());
            let len = key.count_bytes();
            // SAFETY: the memory index, mock context, and key remain live and unchanged.
            let it = unsafe {
                TagIndex_OpenReader(c_index.0, sctx, tag, len, null_mut(), 1.0, 0, null_mut())
            };
            // SAFETY: a non-null result is initialized and remains live until `Free` below.
            let (read, free) =
                unsafe { it.as_ref() }.map(|it| (it.Read.unwrap(), it.Free.unwrap()))?;
            let docs = count_docs(scan, || {
                // SAFETY: `it` is the live, exclusively owned reader that supplied `read`.
                (unsafe { read(it) }) == ffi::IteratorStatus_ITERATOR_OK
            });
            // SAFETY: the borrow used to copy the callbacks has ended and this is the sole owner.
            unsafe { free(it) };
            Some(docs)
        };
        let run_rust = || {
            // SAFETY: `rust_ptr` points to the owning stack slot, which stays live and fixed.
            let lookup = unsafe { TrieLookup::new(rust_ptr) };
            // SAFETY: the index is live and there are no writes while this reference is used.
            let index = unsafe { rust_ptr.as_ref() };
            // SAFETY: 1. The index is unchanged; 2. `mock` owns the live context and spec;
            // 3. `lookup` above was created from the same pointer as `index`.
            let mut it = unsafe { index.open_reader(mock.sctx(), black_box(tag), 1.0, 0, lookup) }?;
            Some(count_docs(scan, || it.read().unwrap().is_some()))
        };
        pair(c, &format!("tag/reader/{name}"), run_c, run_rust);
    }
}

criterion_group!(benches, preprocessing, indexing, readers);
criterion_main!(benches);
