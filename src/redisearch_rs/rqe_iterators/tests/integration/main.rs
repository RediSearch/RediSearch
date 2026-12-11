/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/
#![cfg_attr(miri, allow(dead_code, unused_imports))]
mod utils;

mod c2rust;
mod constant_bound;
mod contract_checker;
mod deferred;
mod empty;
#[cfg(not(miri))]
mod format_g;
mod index_load;
mod interop;
mod maybe_empty;
mod min_heap;
mod profilable;
mod profile;
#[cfg(not(miri))]
mod profile_print;
mod score_bound;
mod score_bound_composition;
mod score_bound_deadline;
mod score_bound_list;
mod score_bound_reader;
mod score_bound_topk;
mod score_bound_windows;
mod timeout_context;
mod wildcard;
