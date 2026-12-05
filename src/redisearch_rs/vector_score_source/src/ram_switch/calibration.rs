/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Coefficients and initial policy exported from the in-memory latency matrix.

use super::{FilterKind, Start};

pub(super) fn initial(n: usize, estimated_matches: usize) -> Start {
    if estimated_matches as f64 / n as f64 <= 0.24997977 {
        Start::BruteForce
    } else {
        if estimated_matches <= 550053 {
            if estimated_matches <= 500253 {
                Start::Batches
            } else {
                Start::BruteForce
            }
        } else {
            if estimated_matches <= 28333293 {
                if estimated_matches <= 25012355 {
                    Start::Batches
                } else {
                    Start::BruteForce
                }
            } else {
                Start::Batches
            }
        }
    }
}

pub(super) fn brute_force_coefficients(kind: FilterKind) -> [f64; 5] {
    match kind {
        FilterKind::Tag => [
            4.8134726802,
            0.9835310059,
            0.5187029444,
            0.7846561046,
            0.0035268593,
        ],
        FilterKind::Not => [
            4.8013530995,
            1.0025013500,
            0.4148296821,
            0.4688282914,
            0.0004920983,
        ],
        FilterKind::Intersect => [
            5.2863584518,
            1.0016324034,
            0.3710261005,
            0.6738188012,
            0.0006472682,
        ],
        FilterKind::Union => [
            5.2866762055,
            1.0024307789,
            0.3876656730,
            0.5604048634,
            0.0004216965,
        ],
    }
}
