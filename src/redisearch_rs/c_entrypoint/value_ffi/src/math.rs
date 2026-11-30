/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::ffi::c_int;

use crate::util::{expect_shared_value, try_value};
use ffi::{
    EXPR_EVAL_OK, ExprEval, RSFunction, RSFunctionRegistry_RegisterFunction, RSValue,
    RSValueType_RSValueType_Number,
};
use value::Value;

macro_rules! math_callback {
    ($operation:path) => {{
        /// # Safety
        ///
        /// 1. `argv` must point to one initialized argument slot. A non-null
        ///    argument must point to a [valid] [`Value`] for the call.
        /// 2. `result` must point to a [valid], uniquely owned, non-static
        ///    result value that the evaluator has exclusive access to.
        ///
        /// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
        unsafe extern "C" fn evaluate(
            _ctx: *mut ExprEval,
            argv: *mut *mut RSValue,
            argc: usize,
            result: *mut RSValue,
        ) -> c_int {
            debug_assert_eq!(argc, 1);
            // SAFETY: The evaluator initializes the argument slot before calling us (1).
            let arg = unsafe { argv.read() };
            // SAFETY: The evaluator retains the argument for the duration of the call (1).
            let number = unsafe { try_value(arg.cast()) }.and_then(Value::to_number);
            // Failed coercion produces a numeric NaN and still succeeds.
            let number = number.map_or(f64::NAN, $operation);

            // SAFETY: The evaluator provides its own uniquely owned result slot (2).
            let mut result = unsafe { expect_shared_value(result.cast()) };
            result.set_value(Value::Number(number));
            EXPR_EVAL_OK as c_int
        }

        let callback: RSFunction = Some(evaluate);
        callback
    }};
}

/// Register the unary math functions with the C expression evaluator.
///
/// # Safety
///
/// 1. The caller must have exclusive access to the global function registry while
///    registering callbacks.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn RegisterMathFunctions() {
    let functions = [
        (c"log", math_callback!(f64::ln)),
        (c"floor", math_callback!(f64::floor)),
        (c"abs", math_callback!(f64::abs)),
        (c"ceil", math_callback!(f64::ceil)),
        (c"sqrt", math_callback!(f64::sqrt)),
        (c"log2", math_callback!(f64::log2)),
        (c"exp", math_callback!(f64::exp)),
    ];

    for (name, callback) in functions {
        // SAFETY: The caller gives us exclusive access to the registry. The name
        // has static lifetime, and the callback expects the registered arity.
        unsafe {
            RSFunctionRegistry_RegisterFunction(
                name.as_ptr(),
                callback,
                RSValueType_RSValueType_Number,
                1,
                1,
            );
        }
    }
}
