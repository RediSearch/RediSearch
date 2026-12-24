/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::ffi::{CStr, CString, c_char};
use std::ptr::NonNull;
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::level_filters::LevelFilter;

/// Parses a redis `loglevel` config value into a `tracing` level.
///
/// # Panics
///
/// Panics if `level` is not valid UTF-8, or is not one of the redis log levels
/// `debug`, `verbose`, `notice`, or `warning`.
///
/// # Safety
///
/// `level` must point to a valid, null-terminated C string.
unsafe fn parse_level(level: *const c_char) -> LevelFilter {
    // Safety: the caller guarantees a valid, null-terminated C string.
    let level = unsafe { CStr::from_ptr(level) };
    let level = level.to_str().expect("redis loglevel must be valid UTF-8");

    match level {
        "debug" => LevelFilter::TRACE,
        "verbose" => LevelFilter::DEBUG,
        "notice" => LevelFilter::INFO,
        "warning" => LevelFilter::WARN,
        "nothing" => LevelFilter::OFF,
        other => panic!("invalid redis loglevel: {other:?}"),
    }
}

/// Initializes a global subscriber that reports Rust `tracing` traces through `redismodule` logging.
///
/// `level` is the initial redis `loglevel` config value the filter is set to.
///
/// A null `ctx` is accepted: traces are then logged through a null module
/// context, which `RedisModule_Log` explicitly permits.
///
/// # Safety
///
/// `level` must point to a valid, null-terminated C string. `ctx` must either
/// be null or point to a valid `RedisModuleCtx`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn TracingRedisModule_Init(
    ctx: *mut redis_module::RedisModuleCtx,
    level: *const c_char,
) {
    // Safety: forwarded to the caller's contract on `level`.
    let level = unsafe { parse_level(level) };
    tracing_redismodule::init(NonNull::new(ctx), level);
}

/// Updates the `tracing` log level filter from a redis `loglevel` config value
/// (one of `debug`, `verbose`, `notice`, `warning`).
///
/// # Safety
///
/// `level` must point to a valid, null-terminated C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn TracingRedisModule_SetLogLevel(level: *const c_char) {
    // Safety: forwarded to the caller's contract on `level`.
    let level = unsafe { parse_level(level) };
    tracing_redismodule::set_log_level(level);
}

/// Details of a Rust panic, stashed by the hook installed in
/// [`RustPanicHook_Init`] and emitted inside the crash report by
/// [`AddToInfo_RustBacktrace`].
///
/// Values are stored without truncation as null-terminated C strings. Interior
/// null bytes are sanitized by [`info_cstring`]. `payload` and `location`
/// match the rendering of the hook's `tracing::error!` log line: the literal
/// `None` for a non-string payload or a missing location. `recorded_at` is
/// captured at hook time by [`format_utc_timestamp`]. The backtrace is also
/// captured and rendered by the hook so the fatal-signal callback only reads
/// immutable buffers.
///
/// The stash outlives the panic: a panic crossing an `extern "C"` boundary
/// aborts right away, but a panic that unwinds and is caught, or one on a
/// Rust-only thread, leaves the stash populated until a later, possibly
/// unrelated crash, where it reads as that crash's cause. `recorded_at` lets
/// the reader tell the two apart by comparing it against the crash log line's
/// own timestamp prefix.
struct StashedPanic {
    payload: CString,
    location: CString,
    recorded_at: CString,
    backtrace: CString,
}

/// The process-wide stash, written by the hook installed in
/// [`RustPanicHook_Init`] and read by [`AddToInfo_RustBacktrace`].
///
/// A [`OnceLock`] rather than a mutex: [`AddToInfo_RustBacktrace`] runs from
/// Redis's fatal signal handler, where pthread_mutex_lock is not
/// async-signal-safe. First-write-wins: the hook fires twice per crash (the
/// real panic, then the nested "panic in a function that cannot unwind"
/// panic at the `extern "C"` boundary), and the second `set` is dropped.
static PANIC_STASH: OnceLock<StashedPanic> = OnceLock::new();

/// Initialize RediSearch's panic hook, without replacing the pre-existing panic hook (if any).
///
/// Panic messages will be logged through `tracing` at the `ERROR` level, and
/// stashed in [`PANIC_STASH`] for [`AddToInfo_RustBacktrace`] to include in
/// the crash report.
#[unsafe(no_mangle)]
pub extern "C" fn RustPanicHook_Init() {
    let previous_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |panic_info| {
        let payload = panic_info.payload_as_str().unwrap_or("None");
        let location = panic_info
            .location()
            .map_or("None".to_owned(), |location| location.to_string());
        tracing::error!(
            panic.payload = panic_info.payload_as_str(),
            panic.location = panic_info.location().map(|l| l.to_string()),
            "A panic occurred in the Rust code",
        );

        // The log line above lands above the crash report's START marker,
        // outside the span users are asked to copy; the stash rides the
        // module INFO callback instead, which runs inside the report. Avoid
        // rebuilding it when the hook fires again for the nested FFI panic.
        if PANIC_STASH.get().is_none() {
            let _ = PANIC_STASH.set(StashedPanic {
                payload: info_cstring(payload),
                location: info_cstring(location),
                recorded_at: info_cstring(format_utc_timestamp(SystemTime::now())),
                backtrace: info_cstring(std::backtrace::Backtrace::force_capture().to_string()),
            });
        }

        // Invoke the previous panic hook, if any.
        previous_hook(panic_info);
    }));
}

/// Formats `now` as `YYYY-MM-DD HH:MM:SS UTC`, truncated to whole seconds.
///
/// Hand-rolled rather than taken from a date crate: this one timestamp is the
/// crate's only date handling, and `chrono`, which did it before, is flagged
/// as unmaintained (RUSTSEC-2026-0543).
fn format_utc_timestamp(now: SystemTime) -> String {
    // Floor towards the past, so pre-epoch times land in the right second.
    let secs = match now.duration_since(UNIX_EPOCH) {
        Ok(after) => i64::try_from(after.as_secs()).unwrap_or(i64::MAX),
        Err(before) => {
            let before = before.duration();
            let whole = i64::try_from(before.as_secs()).unwrap_or(i64::MAX);
            -whole - i64::from(before.subsec_nanos() > 0)
        }
    };
    let (year, month, day) = civil_from_days(secs.div_euclid(SECS_PER_DAY));
    let secs_of_day = secs.rem_euclid(SECS_PER_DAY);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02} UTC",
        secs_of_day / 3600,
        secs_of_day % 3600 / 60,
        secs_of_day % 60
    )
}

const SECS_PER_DAY: i64 = 86_400;

/// Converts days since 1970-01-01 to a proleptic Gregorian `(year, month, day)`.
///
/// Howard Hinnant's `civil_from_days`
/// (<https://howardhinnant.github.io/date_algorithms.html#civil_from_days>):
/// it counts in 400-year eras that start on March 1st, so the leap day falls
/// at the end of each year of the era.
const fn civil_from_days(days: i64) -> (i64, i64, i64) {
    // Shift the epoch from 1970-01-01 to 0000-03-01.
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    // Months counted from March: 0 is March, 11 is February.
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = year_of_era + era * 400 + if month <= 2 { 1 } else { 0 };
    (year, month, day)
}

/// Converts `value` into the null-terminated C string expected by the
/// `RedisModule_Info*` functions.
///
/// For perf purposes, we strive to avoid allocating a new buffer if possible,
/// i.e. if `value` is already owned and doesn't contain any null bytes.
/// Interior null bytes are replaced with `?`.
fn info_cstring(value: impl Into<Vec<u8>>) -> CString {
    match CString::new(value) {
        Ok(cstr) => cstr,
        Err(err) => {
            let mut bytes = err.into_vec();
            for byte in &mut bytes {
                if *byte == 0 {
                    *byte = b'?';
                }
            }
            // SAFETY: We just replaced all null bytes with '?'.
            unsafe { CString::from_vec_unchecked(bytes) }
        }
    }
}

/// Add the stashed Rust panic backtrace to the crash report.
///
/// When no Rust panic was stashed, this is a no-op. In particular, a C crash
/// does not attempt to initialize or capture a Rust backtrace from the fatal
/// signal handler.
///
/// A null `ctx` is a no-op.
///
/// # Safety
///
/// `ctx` must either be null or point to a [valid] `RedisModuleInfoCtx`.
///
/// [valid]: https://doc.rust-lang.org/std/ptr/index.html#safety
#[unsafe(no_mangle)]
pub unsafe extern "C" fn AddToInfo_RustBacktrace(ctx: *mut redis_module::RedisModuleInfoCtx) {
    if ctx.is_null() {
        return;
    }

    let Some(stashed) = PANIC_STASH.get() else {
        return;
    };

    // SAFETY: `RedisModule_InfoAddSection` has been initialized during module load.
    let info_add_section = unsafe { redis_module::RedisModule_InfoAddSection.unwrap() };
    // SAFETY: `RedisModule_InfoAddFieldCString` has been initialized during module load.
    let info_add_field_cstring = unsafe { redis_module::RedisModule_InfoAddFieldCString.unwrap() };

    // SAFETY: `ctx` is a valid pointer to a `RedisModuleInfoCtx`.
    unsafe { info_add_section(ctx, c"rust_backtrace".as_ptr()) };

    let add_field = |name: &CStr, value: &CStr| {
        // SAFETY: `ctx` is valid, while the references guarantee that both strings are
        // null-terminated and remain alive for the duration of the call.
        unsafe { info_add_field_cstring(ctx, name.as_ptr(), value.as_ptr()) };
    };
    add_field(c"panic_payload", &stashed.payload);
    add_field(c"panic_location", &stashed.location);
    add_field(c"panic_recorded_at", &stashed.recorded_at);
    add_field(c"backtrace", &stashed.backtrace);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, UNIX_EPOCH};

    fn after_epoch(secs: u64) -> SystemTime {
        UNIX_EPOCH + Duration::from_secs(secs)
    }

    #[test]
    fn formats_timestamp_as_utc() {
        assert_eq!(format_utc_timestamp(UNIX_EPOCH), "1970-01-01 00:00:00 UTC");
        assert_eq!(
            format_utc_timestamp(after_epoch(1_000_000_000)),
            "2001-09-09 01:46:40 UTC"
        );
        assert_eq!(
            format_utc_timestamp(after_epoch(1_735_689_599)),
            "2024-12-31 23:59:59 UTC"
        );
        // Sub-second precision is dropped, not rounded.
        assert_eq!(
            format_utc_timestamp(after_epoch(59) + Duration::from_millis(999)),
            "1970-01-01 00:00:59 UTC"
        );
    }

    #[test]
    fn formats_leap_days() {
        // 2000 is a leap year: divisible by 400.
        assert_eq!(
            format_utc_timestamp(after_epoch(951_782_400)),
            "2000-02-29 00:00:00 UTC"
        );
        // 2100 is not: divisible by 100 but not by 400.
        assert_eq!(
            format_utc_timestamp(after_epoch(4_107_542_399)),
            "2100-02-28 23:59:59 UTC"
        );
        assert_eq!(
            format_utc_timestamp(after_epoch(4_107_542_400)),
            "2100-03-01 00:00:00 UTC"
        );
    }

    #[test]
    fn formats_times_before_the_epoch() {
        assert_eq!(
            format_utc_timestamp(UNIX_EPOCH - Duration::from_millis(500)),
            "1969-12-31 23:59:59 UTC"
        );
        assert_eq!(
            format_utc_timestamp(UNIX_EPOCH - Duration::from_secs(2_208_988_800)),
            "1900-01-01 00:00:00 UTC"
        );
    }

    const fn is_leap_year(year: i64) -> bool {
        (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
    }

    const fn days_in_month(year: i64, month: i64) -> i64 {
        match month {
            2 if is_leap_year(year) => 29,
            2 => 28,
            4 | 6 | 9 | 11 => 30,
            _ => 31,
        }
    }

    /// The date following `(year, month, day)`, from the calendar rules alone, so that it
    /// shares no arithmetic with [`civil_from_days`].
    const fn next_calendar_date((year, month, day): (i64, i64, i64)) -> (i64, i64, i64) {
        if day < days_in_month(year, month) {
            (year, month, day + 1)
        } else if month < 12 {
            (year, month + 1, 1)
        } else {
            (year + 1, 1, 1)
        }
    }

    /// Days in one 400-year Gregorian era, the period of [`civil_from_days`]'s arithmetic.
    const DAYS_PER_ERA: i64 = 146_097;

    // `formats_timestamp_as_utc` pins day 0 to 1970-01-01. From that anchor, "each day is
    // followed by the next calendar date" determines every date, so the two tests below check
    // that successor rule rather than individual dates.

    // Exhaustive over more than a full era on each side of the epoch. The century and 400-year
    // corrections change the result on only a handful of days per era, which random sampling
    // rarely hits.
    #[test]
    #[cfg_attr(miri, ignore = "hundreds of thousands of iterations")]
    fn every_day_of_an_era_is_followed_by_the_next_calendar_date() {
        for days in -(DAYS_PER_ERA + 1)..=DAYS_PER_ERA + 1 {
            let date = civil_from_days(days);
            assert_eq!(
                civil_from_days(days + 1),
                next_calendar_date(date),
                "day {days}"
            );
        }
    }

    proptest::proptest! {
        // Eras far from the epoch, where the era arithmetic itself is under test.
        #[test]
        fn distant_days_are_followed_by_the_next_calendar_date(
            // About ±5.5 million years.
            days in -2_000_000_000i64..2_000_000_000,
        ) {
            let (year, month, day) = civil_from_days(days);
            proptest::prop_assert!((1..=12).contains(&month));
            proptest::prop_assert!((1..=days_in_month(year, month)).contains(&day));
            proptest::prop_assert_eq!(civil_from_days(days + 1), next_calendar_date((year, month, day)));
        }
    }

    #[test]
    fn info_cstring_replaces_interior_null_bytes() {
        assert_eq!(info_cstring("a\0b").to_bytes(), b"a?b");
        assert_eq!(info_cstring("clean").to_bytes(), b"clean");
    }
}
