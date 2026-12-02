/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use crate::utils::{Mock, MockRevalidateResult};
use index_spec::IndexSpecReadGuard;
use rqe_core::{DocId, FieldMask};
use rqe_iterators::{
    RQEIterator, RQEIteratorBoxed, RQESuspendedIterator, RQEValidateStatus, ResumeOutcome,
    TypeErasedRQEIterator,
};

/// Schedule every child position and resume outcome independently, including error teardown.
#[rstest_reuse::template]
#[rstest::rstest]
fn child_resume_cases(
    #[values(0, 1, 2)] position: usize,
    #[values(
        MockRevalidateResult::Ok,
        MockRevalidateResult::Move,
        MockRevalidateResult::Abort,
        MockRevalidateResult::TimedOut
    )]
    outcome: MockRevalidateResult,
) {
}

/// Put an outcome at one child position while the remaining children resume unchanged.
pub(crate) fn children<'index>(
    docs: [[DocId; 4]; 3],
    position: usize,
    outcome: MockRevalidateResult,
) -> Vec<TypeErasedRQEIterator<'index>> {
    docs.into_iter()
        .enumerate()
        .map(|(i, docs)| {
            let child = Mock::new(docs);
            child.data().set_revalidate_result(if i == position {
                outcome
            } else {
                MockRevalidateResult::Ok
            });
            TypeErasedRQEIterator::new(Box::new(child))
        })
        .collect()
}

/// The outcome shape shared by revalidation and resumption.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    Ok,
    Moved,
    Aborted,
    Failed,
}

/// Read an iterator to completion, collecting the document IDs it yields.
pub(crate) fn drain<'index>(it: &mut impl RQEIterator<'index>) -> Vec<DocId> {
    let mut seen = Vec::new();
    while let Some(doc) = it.read().expect("read failed") {
        seen.push(doc.doc_id);
    }
    seen
}

/// The result a parent emits after a move or keeps after an unchanged transition.
/// Contributors are counted rather than identified because child removal may reorder them.
#[derive(Debug, PartialEq, Eq)]
struct Published {
    doc_id: DocId,
    freq: u32,
    field_mask: FieldMask,
    entries: usize,
    metrics: usize,
}

fn published<'index>(it: &mut impl RQEIterator<'index>) -> Option<Published> {
    it.current().map(|r| Published {
        doc_id: r.doc_id,
        freq: r.freq,
        field_mask: r.field_mask,
        entries: r.as_aggregate().map_or(0, |aggregate| aggregate.len()),
        metrics: r.metrics.len(),
    })
}

/// Require revalidation and resumption to agree on the outcome, published result and unread tail.
#[track_caller]
pub(crate) fn assert_paths_agree<'index, I: RQEIteratorBoxed<'index>>(
    what: &str,
    guard: &IndexSpecReadGuard<'index>,
    build: impl Fn() -> Box<I>,
) {
    let mut legacy = build();
    let legacy_outcome = match legacy.revalidate(guard) {
        Ok(RQEValidateStatus::Ok) => Outcome::Ok,
        Ok(RQEValidateStatus::Moved { .. }) => Outcome::Moved,
        Ok(RQEValidateStatus::Aborted) => Outcome::Aborted,
        Err(_) => Outcome::Failed,
    };
    // An aborted or failed iterator is dropped rather than used, so there is
    // nothing left to read on either path.
    let (legacy_published, legacy_tail) = match legacy_outcome {
        Outcome::Ok | Outcome::Moved => (published(&mut *legacy), drain(&mut *legacy)),
        Outcome::Aborted | Outcome::Failed => (None, Vec::new()),
    };

    let (resumed_outcome, resumed_published, resumed_tail) = match build().suspend().resume(guard) {
        Ok(ResumeOutcome::Ok(mut it)) => (Outcome::Ok, published(&mut *it), drain(&mut *it)),
        Ok(ResumeOutcome::Moved(mut it)) => (Outcome::Moved, published(&mut *it), drain(&mut *it)),
        Ok(ResumeOutcome::Aborted) => (Outcome::Aborted, None, Vec::new()),
        Err(_) => (Outcome::Failed, None, Vec::new()),
    };

    assert_eq!(
        legacy_outcome, resumed_outcome,
        "{what}: the two paths disagree on the outcome",
    );
    assert_eq!(
        legacy_published, resumed_published,
        "{what}: the two paths disagree on the published result",
    );
    assert_eq!(
        legacy_tail, resumed_tail,
        "{what}: the two paths disagree on what is read afterwards",
    );
}
