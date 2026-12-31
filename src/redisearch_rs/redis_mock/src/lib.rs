/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! `redis_mock` provides alternative implementations for some of the symbols in
//! [Redis modules' API](https://redis.io/docs/latest/develop/reference/modules/modules-api-ref/).
//!
//! In particular, it redirects [its heap allocation facilities](https://redis.io/docs/latest/develop/reference/modules/modules-api-ref/#heap-allocation-raw-functions)
//! to libc and installs [`allocator::MockAllocator`] for Rust allocations.
//! This is particularly useful when benchmarking a Rust re-implementation against the original
//! C code, since it levels the playing field by forcing both to use the same memory allocator.

pub mod allocator;
pub mod call;
pub mod cluster;
pub mod context;
pub mod globals;
pub mod key;
pub mod log;
pub mod reply;
pub mod scan_key_cursor;
pub mod string;
pub mod string_to_number;

use std::ffi::{CString, c_char};

use call::*;
use cluster::*;

// C variadic shims from `variadic_shims.c` (see build.rs).
unsafe extern "C" {
    /// Mock of `RedisModule_HashGet`; forwards to [`key::RedisMock_HashGetFixed`].
    fn RedisMock_HashGet(
        key: *mut redis_module::raw::RedisModuleKey,
        flags: ::std::ffi::c_int,
        ...
    ) -> ::std::ffi::c_int;
}
use context::*;
pub use ffi;
use key::*;
use log::*;
use redis_module::KeyType;
use reply::*;
use scan_key_cursor::*;
use string::*;
use string_to_number::*;

/// A test context that can be used to hold state for testing with the mock.
pub struct TestContext {
    /// The key type that will be returned by `RedisModule_KeyType` when opening a key with this context.
    pub(crate) open_key_type: redis_module::KeyType,

    /// Contains key value pairs to be injected during scan key cursor iterations or
    /// HGETALL calls.
    key_value_injections: Vec<(CString, CString)>,
}

/// A builder for [TestContext] to ensure the internal vectors will not grow after construction.
///
/// A grow on the internal vectors would invalidate any pointers handed out.
pub struct TestContextBuilder {
    inner: TestContext,
}

impl TestContextBuilder {
    pub fn set_key_values(&mut self, kvs: Vec<(CString, CString)>) {
        self.inner.key_value_injections = kvs;
    }

    pub fn inject_key_value(&mut self, key: CString, value: CString) {
        self.inner.key_value_injections.push((key, value));
    }

    pub const fn with_key_type(&mut self, ty: &redis_module::KeyType) -> &mut Self {
        // todo: Implement Clone and or Copy for KeyType in redis-module crate
        // to avoid this match, it is not needless as we cannot move out from
        // `text_ctx`. An alternative is to use `num_traits` crate, but then we have
        // convert to u32 and back which is unnecessary code bloat, still.
        // See MOD-12173
        self.inner.open_key_type = match ty {
            KeyType::Empty => KeyType::Empty,
            KeyType::String => KeyType::String,
            KeyType::List => KeyType::List,
            KeyType::Set => KeyType::Set,
            KeyType::ZSet => KeyType::ZSet,
            KeyType::Hash => KeyType::Hash,
            KeyType::Module => KeyType::Module,
            KeyType::Stream => KeyType::Stream,
        };
        self
    }

    pub fn build(self) -> TestContext {
        self.inner
    }
}

impl TestContext {
    pub const fn builder() -> TestContextBuilder {
        TestContextBuilder {
            inner: Self {
                key_value_injections: vec![],
                open_key_type: redis_module::KeyType::Empty,
            },
        }
    }

    pub const fn access_key_values(&self) -> &Vec<(CString, CString)> {
        &self.key_value_injections
    }
}

impl Default for TestContext {
    fn default() -> Self {
        Self::builder().build()
    }
}

/// Initializes the Redis module mock by binding the relevant symbols.
///
/// This function must be called before mocks of Redis module API functions
/// are called by test code.
#[expect(clippy::undocumented_unsafe_blocks)]
pub fn init_redis_module_mock() {
    // register string methods
    unsafe { redis_module::raw::RedisModule_CreateString = Some(RedisModule_CreateString) };
    unsafe { redis_module::raw::RedisModule_StringPtrLen = Some(RedisModule_StringPtrLen) };
    unsafe { redis_module::raw::RedisModule_FreeString = Some(RedisModule_FreeString) };
    unsafe { redis_module::raw::RedisModule_Strdup = Some(RedisModule_Strdup) };
    unsafe {
        redis_module::raw::RedisModule_TrimStringAllocation = Some(RedisModule_TrimStringAllocation)
    };
    unsafe { redis_module::raw::RedisModule_HoldString = Some(RedisModule_HoldString) };
    unsafe { redis_module::raw::RedisModule_RetainString = Some(RedisModule_RetainString) }

    // We have to use the same type of transmute as for RedisModule_CallHgetAll because of the variadic arguments.
    let raw_ptr = RedisModule_CreateStringPrintf as *const ();
    let create_string_printf = unsafe {
        std::mem::transmute::<
            *const (),
            unsafe extern "C" fn(
                *mut redis_module::RedisModuleCtx,
                *const c_char,
                ...
            ) -> *mut redis_module::RedisModuleString,
        >(raw_ptr)
    };
    unsafe { redis_module::raw::RedisModule_CreateStringPrintf = Some(create_string_printf) };

    // register cluster methods
    // SAFETY: tests install the mock before any C code reads this API pointer.
    unsafe { redis_module::raw::RedisModule_ClusterKeySlotC = Some(RedisModule_ClusterKeySlotC) };

    // register key methods
    unsafe { redis_module::raw::RedisModule_OpenKey = Some(RedisModule_OpenKey) };
    unsafe { redis_module::raw::RedisModule_CloseKey = Some(RedisModule_CloseKey) };
    unsafe { redis_module::raw::RedisModule_KeyType = Some(RedisModule_KeyType) };

    // register string-to-number conversions
    unsafe { redis_module::raw::RedisModule_StringToLongLong = Some(RedisModule_StringToLongLong) };
    unsafe { redis_module::raw::RedisModule_StringToDouble = Some(RedisModule_StringToDouble) };

    // register scan key cursor methods
    unsafe { redis_module::raw::RedisModule_ScanCursorCreate = Some(RedisModule_ScanCursorCreate) };
    unsafe {
        redis_module::raw::RedisModule_ScanCursorDestroy = Some(RedisModule_ScanCursorDestroy)
    };
    unsafe { redis_module::raw::RedisModule_ScanKey = Some(RedisModule_ScanKey) };
    unsafe { redis_module::raw::RedisModule_HashGet = Some(RedisMock_HashGet) };

    // Register call reply functions
    unsafe { redis_module::raw::RedisModule_CallReplyType = Some(RedisModule_CallReplyType) };
    unsafe { redis_module::raw::RedisModule_CallReplyLength = Some(RedisModule_CallReplyLength) };
    unsafe {
        redis_module::raw::RedisModule_CallReplyArrayElement =
            Some(RedisModule_CallReplyArrayElement)
    };
    unsafe {
        redis_module::raw::RedisModule_CallReplyStringPtr = Some(RedisModule_CallReplyStringPtr)
    };
    unsafe { redis_module::raw::RedisModule_FreeCallReply = Some(RedisModule_FreeCallReply) };

    // Cast the variadic C function pointer to the expected Redis module function pointer type.
    //
    // The C function signature is: RedisModuleCallReply* RedisModule_CallImpl(RedisModuleCtx *ctx, const char *cmdname, const char *fmt, ...)
    // We use transmute to cast between function pointer types since Rust doesn't support variadic function types
    // in function pointer signatures, but the C ABI will handle the variadic arguments correctly.
    //
    // First cast to raw pointer, then transmute to the expected function pointer type.

    let raw_ptr = RedisModule_CallHgetAll as *const ();
    let new_ftor = unsafe {
        std::mem::transmute::<
            *const (),
            unsafe extern "C" fn(
                *mut redis_module::RedisModuleCtx,
                *const c_char,
                *const c_char,
                ...
            ) -> *mut redis_module::RedisModuleCallReply,
        >(raw_ptr)
    };
    // Safety: This works as long as we only set this once during initialization.
    // in other words, if we want to support different implementations of RedisModule_Call than
    // HgetAll, we would need to add more machinery to swap them safely.
    //
    // In that case a call function that dispatches to different implementations based on the cmdname
    // would be more appropriate.
    unsafe { redis_module::raw::RedisModule_Call = Some(new_ftor) }

    // Register log function.
    // We have to use the same type of transmute as above because of the variadic arguments.
    let raw_ptr = RedisModule_Log as *const ();
    let new_log = unsafe {
        std::mem::transmute::<
            *const (),
            unsafe extern "C" fn(
                *mut redis_module::RedisModuleCtx,
                *const c_char,
                *const c_char,
                ...
            ),
        >(raw_ptr)
    };
    unsafe { redis_module::raw::RedisModule_Log = Some(new_log) };

    // Register RedisModuleCtx functions.
    unsafe {
        redis_module::raw::RedisModule_GetThreadSafeContext = Some(RedisModule_GetThreadSafeContext)
    };
    unsafe {
        redis_module::raw::RedisModule_FreeThreadSafeContext =
            Some(RedisModule_FreeThreadSafeContext)
    };
    unsafe {
        redis_module::raw::RedisModule_SubscribeToServerEvent =
            Some(RedisModule_SubscribeToServerEvent)
    }

    // Register reply functions.
    unsafe {
        redis_module::raw::RedisModule_ReplyWithLongLong = Some(RedisModule_ReplyWithLongLong)
    };
    unsafe { redis_module::raw::RedisModule_ReplyWithDouble = Some(RedisModule_ReplyWithDouble) };
    unsafe {
        redis_module::raw::RedisModule_ReplyWithSimpleString =
            Some(RedisModule_ReplyWithSimpleString)
    };
    unsafe {
        redis_module::raw::RedisModule_ReplyWithStringBuffer =
            Some(RedisModule_ReplyWithStringBuffer)
    };
    unsafe {
        redis_module::raw::RedisModule_ReplyWithEmptyArray = Some(RedisModule_ReplyWithEmptyArray)
    };
    unsafe { redis_module::raw::RedisModule_ReplyWithArray = Some(RedisModule_ReplyWithArray) };
    unsafe { redis_module::raw::RedisModule_ReplyWithMap = Some(RedisModule_ReplyWithMap) };
    unsafe {
        redis_module::raw::RedisModule_ReplySetArrayLength = Some(RedisModule_ReplySetArrayLength)
    };
    unsafe {
        redis_module::raw::RedisModule_ReplySetMapLength = Some(RedisModule_ReplySetMapLength)
    };
}

/// Define an empty stub function for the given list of C symbols.
/// This is used to define C functions the linker requires but which are not actually used by Rust
/// benches or tests.
#[macro_export]
macro_rules! stub_c_fn {
    ($($fn_name:ident),* $(,)?) => {
        $(
            #[unsafe(no_mangle)]
            pub extern "C" fn $fn_name() {
                panic!(concat!(stringify!($fn_name), " should not be called by any of the benchmarks"));
            }
        )*
    };
}

#[macro_export]
/// Defines Redis' allocation symbols and installs [`allocator::MockAllocator`]
/// as Rust's global allocator so buffers can cross between C and Rust.
///
/// It also defines empty stub functions for other C symbols that are not used by Rust.
///
/// It's designed to be used in tests and benchmarks.
/// `with_allocator Type = value` installs a custom allocator instead; it must
/// delegate successful allocations to [`allocator::MockAllocator`].
/// Append `, alloc = allocate, free = deallocate` to initialize the Redis callbacks
/// before Rust's allocator can use them. Both callbacks must use the mock allocation family.
macro_rules! mock_or_stub_missing_redis_c_symbols {
    () => {
        $crate::mock_or_stub_missing_redis_c_symbols!(
            with_allocator $crate::allocator::MockAllocator = $crate::allocator::MOCK_ALLOCATOR
        );
    };
    (with_allocator $allocator:ty = $value:expr) => {
        $crate::mock_or_stub_missing_redis_c_symbols!(
            with_allocator $allocator = $value, alloc = rm_alloc_impl, free = rm_free_impl
        );
    };
    (with_allocator $allocator:ty = $value:expr, alloc = $alloc:path, free = $free:path) => {
        #[global_allocator]
        static REDIS_MOCK_ALLOCATOR: $allocator = $value;

        #[unsafe(no_mangle)]
        unsafe extern "C" fn rm_alloc_impl(size: usize) -> *mut std::ffi::c_void {
            $crate::allocator::alloc_shim(size)
        }

        #[unsafe(no_mangle)]
        unsafe extern "C" fn rm_calloc_impl(nmemb: usize, size: usize) -> *mut std::ffi::c_void {
            $crate::allocator::calloc_shim(nmemb, size)
        }

        #[unsafe(no_mangle)]
        unsafe extern "C" fn rm_realloc_impl(
            ptr: *mut std::ffi::c_void,
            size: usize,
        ) -> *mut std::ffi::c_void {
            // SAFETY: 1. Redis callers pass null or transfer a live system allocation.
            unsafe { $crate::allocator::realloc_shim(ptr, size) }
        }

        #[unsafe(no_mangle)]
        unsafe extern "C" fn rm_free_impl(ptr: *mut std::ffi::c_void) {
            // SAFETY: 1. Redis callers transfer a live, exclusively owned system allocation or null.
            unsafe { $crate::allocator::free_shim(ptr) }
        }

        #[unsafe(no_mangle)]
        #[allow(non_upper_case_globals)]
        pub static mut RedisModule_Alloc: unsafe extern "C" fn(usize) -> *mut std::ffi::c_void =
            $alloc;

        #[unsafe(no_mangle)]
        #[allow(non_upper_case_globals)]
        pub static mut RedisModule_Calloc: unsafe extern "C" fn(
            usize,
            usize,
        ) -> *mut std::ffi::c_void = rm_calloc_impl;

        #[unsafe(no_mangle)]
        #[allow(non_upper_case_globals)]
        pub static mut RedisModule_Realloc: unsafe extern "C" fn(
            *mut std::ffi::c_void,
            usize,
        ) -> *mut std::ffi::c_void = rm_realloc_impl;

        #[unsafe(no_mangle)]
        #[allow(non_upper_case_globals)]
        pub static mut RedisModule_Free: unsafe extern "C" fn(*mut std::ffi::c_void) = $free;

        // Those C symbols are required for the C code to link correctly, but they are never invoked in
        // our tests or benchmarks.
        // They are all SSL-related symbols provided by OpenSSL.
        $crate::stub_c_fn! {
            ERR_clear_error,
            ERR_peek_last_error,
            ERR_reason_error_string,
            SSL_connect,
            SSL_ctrl,
            SSL_CTX_ctrl,
            SSL_CTX_free,
            SSL_CTX_load_verify_locations,
            SSL_CTX_new,
            SSL_CTX_set_default_passwd_cb,
            SSL_CTX_set_default_passwd_cb_userdata,
            SSL_CTX_set_default_verify_paths,
            SSL_CTX_set_options,
            SSL_CTX_set_verify,
            SSL_CTX_use_certificate_chain_file,
            SSL_CTX_use_PrivateKey_file,
            SSL_free,
            SSL_get0_param,
            SSL_get_error,
            SSL_new,
            SSL_read,
            SSL_set_connect_state,
            SSL_set_fd,
            SSL_write,
            TLS_client_method,
            X509_VERIFY_PARAM_add1_host,
            X509_VERIFY_PARAM_set_hostflags,
            // DocIdMeta symbols used by RediSearch C code. Every non-static symbol of
            // `doc_id_meta.c` must be listed: leaving one out lets the linker pull the real
            // object out of `libredisearch_c_bundle.a`, which then collides with these stubs.
            DocIdMeta_Get,
            DocIdMeta_Set,
            DocIdMeta_Delete,
            DocIdMeta_Init,
            DocIdMeta_PruneDeletedSpecs,
            DocIdMeta_SetForgetDocIdMetadata,
            DocIdMeta_GetWithOpenKey,
            DocIdMeta_GetEntry,
            DocIdMeta_GetEntryWithOpenKey,
            DocIdMeta_SetWithOpenKey,
            DocIdMeta_DeleteWithOpenKey,
            DocIdMeta_Clear,
        }
    };
}
