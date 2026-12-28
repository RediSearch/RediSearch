/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use libc::size_t;
use query_error::opaque::OpaqueQueryError;
use query_error::{QueryError, QueryErrorCode};
use redis_module::raw::RedisModuleIO;
use sorting_vector::{RS_SORTABLES_MAX, RSSortingVector};
use std::ffi::{CStr, c_char};
use std::slice;
use value::SharedValue;
use value_ffi::RSValue;
use value_ffi::util::into_shared_value;

// Verify that the ThinVec<SharedValue, u32> heap header has no padding before data,
// so the C inline helpers can use a fixed offset of `sizeof(Header<u64>)` = 16 bytes.
const _: () = assert!(thin_vec::layout::header_field_padding::<SharedValue, u64>() == 0);

// Verify that RSSortingVector is pointer-sized (repr(transparent) over ThinVec).
const _: () = assert!(std::mem::size_of::<RSSortingVector>() == std::mem::size_of::<usize>());

/// Initializes an empty `RSSortingVector`.
///
/// No heap allocation is performed.
#[unsafe(no_mangle)]
#[expect(
    clippy::missing_const_for_fn,
    reason = "extern \"C\" functions cannot be const"
)]
pub extern "C" fn RSSortingVector_Empty() -> RSSortingVector {
    RSSortingVector::empty()
}

/// Returns the memory size of the sorting vector.
///
/// # Safety
///
/// 1. `vec` must be a [valid], non-null pointer to an [`RSSortingVector`] created by [`RSSortingVector_New`] or equivalent.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn RSSortingVector_GetMemorySize(vec: *const RSSortingVector) -> size_t {
    // Safety: The caller must ensure that the pointer is valid (1.)
    let vec = unsafe { vec.as_ref().expect("vec must not be null") };

    vec.get_memory_size() as size_t
}

/// Puts a number (double) at the given index in the sorting vector. If a out of bounds occurs it returns silently.
///
/// # Panics
///
/// Panics if the `idx` is out of bounds for the vector.
///
/// # Safety
///
/// 1. `vec` must be a [valid], non-null pointer to an [`RSSortingVector`] created by [`RSSortingVector_New`] or equivalent.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn RSSortingVector_PutNum(vec: *mut RSSortingVector, idx: size_t, num: f64) {
    // Safety: The caller must ensure that the pointer is valid (1.)
    let vec = unsafe { vec.as_mut() }.expect("vec must not be null");

    vec.try_insert_val(idx, SharedValue::new_num(num))
        .unwrap_or_else(|_| {
            panic!("Index out of bounds: {} >= {}", idx, vec.len());
        });
}

/// Puts a string at the given index in the sorting vector.
///
/// # Panics
///
/// Panics if the `idx` is out of bounds for the vector.
///
/// # Safety
///
/// 1. `vec` must be a [valid], non-null pointer to an [`RSSortingVector`] created by [`RSSortingVector_New`] or equivalent.
/// 2. `str` must be a [valid], non-null pointer to a C string (null-terminated).
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn RSSortingVector_PutStr(
    vec: *mut RSSortingVector,
    idx: size_t,
    str: *const c_char,
) {
    // Safety: The caller must ensure that the pointer is valid (1.)
    let vec = unsafe { vec.as_mut() }.expect("vec must not be null");

    // Safety: The caller must ensure str points to a valid C string (2.)
    let str = unsafe { CStr::from_ptr(str) };

    // Safety: The caller must ensure str mist be valid (2.)
    let str = unsafe { slice::from_raw_parts(str.as_ptr().cast(), str.count_bytes()) };

    vec.try_insert_string(idx, str.to_vec())
        .unwrap_or_else(|_| {
            panic!("Index out of bounds: {} >= {}", idx, vec.len());
        });
}

/// Puts a string at the given index in the sorting vector, the string is normalized before being set.
///
/// Returns `true` if the string was successfully normalized and added to the sorting vector.
/// Returns `false` is the string was malformed and was not inserted; the `QueryError` has been set to reflect this.
///
/// # Panics
///
/// - Panics if the `idx` is out of bounds for the vector.
///
/// # Safety
///
/// 1. `vec` must be a [valid], non-null pointer to an [`RSSortingVector`] created by [`RSSortingVector_New`] or equivalent.
/// 2. `str` must be a [valid], non-null pointer to a C string (null-terminated).
/// 3. `status` must have been created by `QueryError_Default`.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn RSSortingVector_PutStrNormalize(
    vec: *mut RSSortingVector,
    idx: libc::size_t,
    str: *const c_char,
    status: *mut OpaqueQueryError,
) -> bool {
    // Safety: The caller must ensure that the pointer is valid (1.)
    let vec = unsafe { vec.as_mut() }.expect("vec must not be null");

    // Safety: The caller must ensure str points to a valid C string (2.)
    let str = unsafe { CStr::from_ptr(str) };

    // Safety: The caller must ensure status points to a valid query error (3.)
    let status =
        unsafe { QueryError::from_opaque_mut_ptr(status) }.expect("status must not be null");

    let Ok(str) = str.to_str() else {
        status.set_code_and_message(QueryErrorCode::BadVal, Some(c"Invalid UTF-8".to_owned()));
        return false;
    };

    vec.try_insert_string_normalize(idx, str)
        .unwrap_or_else(|_| {
            panic!("Index out of bounds: {} >= {}", idx, vec.len());
        });

    true
}

/// Checks the locally verifiable preconditions of a raw byte slice.
#[track_caller]
fn debug_assert_slice_metadata<T>(pointer: *const T, len: usize) {
    debug_assert!(!pointer.is_null(), "slice pointer must not be null");
    debug_assert!(pointer.is_aligned(), "slice pointer must be aligned");
    debug_assert!(
        std::mem::size_of::<T>()
            .checked_mul(len)
            .is_some_and(|bytes| bytes <= isize::MAX as usize),
        "slice size exceeds isize::MAX"
    );
}

/// Normalizes a raw field byte slice using the same contract as
/// [`RSSortingVector_PutStrNormalize`] — stopping at the first embedded NUL byte
/// (`0x00`) and applying Unicode case folding — and returns a newly allocated
/// [`RSValue`] string.
///
/// Returns null if the bytes before the first NUL byte are not valid UTF-8.
///
/// # Safety
///
/// When `len > 0`:
/// 1. `str` must be non-null and [valid] for reads of `len` contiguous initialized bytes within a
///    single allocated object.
/// 2. `len` must not exceed `isize::MAX`.
/// 3. The memory referenced by `str` must not be mutated for the duration of this call.
///
/// When `len == 0`, `str` is not dereferenced and may be null.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn RSSortingVector_NormalizeString(
    str: *const c_char,
    len: libc::size_t,
) -> *mut RSValue {
    let bytes = if len == 0 {
        &[]
    } else {
        debug_assert_slice_metadata(str.cast::<u8>(), len);
        // SAFETY: `len > 0`; caller guarantees `str` is non-null, properly aligned for `u8`,
        // points to `len` initialized bytes within one allocation (1.), `len <= isize::MAX` (2.),
        // and the range is not mutated during this call (3.).
        unsafe { std::slice::from_raw_parts(str.cast::<u8>(), len) }
    };

    let Some(normalized) = sorting_vector::normalize_sort_bytes(bytes) else {
        return std::ptr::null_mut();
    };

    value_ffi::util::into_rs_value(value::SharedValue::new_string(normalized.into_bytes()))
}

/// Puts a value at the given index in the sorting vector. If a out of bounds occurs it returns silently.
///
/// # Panics
///
/// Panics if the `idx` is out of bounds for the vector.
///
/// # Safety
///
/// 1. `vec` must be a [valid], non-null pointer to an [`RSSortingVector`] created by [`RSSortingVector_New`] or equivalent.
/// 2. `val` must be a [valid], non-null pointer must point to a `RSValue`.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn RSSortingVector_PutRSVal(
    vec: *mut RSSortingVector,
    idx: size_t,
    val: *mut RSValue,
) {
    // Safety: The caller must ensure that the pointer is valid (1.)
    let vec = unsafe { vec.as_mut() }.expect("vec must not be null");

    assert!(!val.is_null(), "value must not be null");

    // Safety: The caller must ensure that the pointer is valid (2.)
    let val = unsafe { into_shared_value(val) };

    vec.try_insert_val(idx, val).unwrap_or_else(|_| {
        panic!("Index out of bounds: {} >= {}", idx, vec.len());
    });
}

/// Puts a null at the given index in the sorting vector.  If a out of bounds occurs it returns silently.
///
/// # Panics
///
/// Panics if the `idx` is out of bounds for the vector.
///
/// # Safety
///
/// 1. The pointer must be a [valid] pointer to an [`RSSortingVector`] created by [`RSSortingVector_New`] or equivalent.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn RSSortingVector_PutNull(vec: *mut RSSortingVector, idx: libc::size_t) {
    // Safety: The caller must ensure that the pointer is valid (1.)
    let vec = unsafe { vec.as_mut() }.expect("vec must not be null");

    vec.try_insert_null(idx).unwrap_or_else(|_| {
        panic!("Index out of bounds: {} >= {}", idx, vec.len());
    });
}

/// Creates a new `RSSortingVector` with the given length, returned by value.
///
/// # Panics
///
/// Panics if `len` is greater than [`RS_SORTABLES_MAX`].
#[unsafe(no_mangle)]
pub extern "C" fn RSSortingVector_New(len: size_t) -> RSSortingVector {
    assert!(
        len <= RS_SORTABLES_MAX,
        "RSSortingVector_New called with length greater than RS_SORTABLES_MAX ({RS_SORTABLES_MAX})"
    );

    RSSortingVector::new(len)
}

/// Deallocates the inner values buffer of an [`RSSortingVector`] and zeros the struct.
///
/// Each [`RSValue`] element is dropped (decrementing its refcount) and the heap buffer is freed.
/// After this call the pointed-to struct is in the same state as [`RSSortingVector::empty()`].
/// Passing a null pointer is a no-op.
///
/// # Safety
///
/// 1. `vec` must be either null or a [valid] pointer to an [`RSSortingVector`].
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn RSSortingVector_ClearAndDeAlloc(vec: *mut RSSortingVector) {
    // Safety: The caller must ensure that the pointer is valid (1.)
    if let Some(vec) = unsafe { vec.as_mut() } {
        vec.reset();
    }
}

/// Loads a sorting vector stored in a pre-2.0 doc-table RDB payload; see
/// [`RSSortingVector::load_legacy_rdb`] for the format.
///
/// Returns an empty vector if a read fails. The failure stays recorded on `rdb`,
/// so the caller must check `RedisModule_IsIOError` before reading further.
///
/// # Safety
///
/// 1. `rdb` must be a [valid] pointer to the [`RedisModuleIO`] of the RDB load in
///    progress.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn RSSortingVector_LegacyRdbLoad(rdb: *mut RedisModuleIO) -> RSSortingVector {
    debug_assert!(!rdb.is_null(), "rdb must not be null");

    let mut io = redis_module::RedisModuleIO::new(rdb);
    RSSortingVector::load_legacy_rdb(&mut io).unwrap_or_else(|_| {
        // The caller learns of the failure only through the error recorded on `rdb`.
        debug_assert!(redis_module::raw::is_io_error(rdb));
        RSSortingVector::empty()
    })
}
