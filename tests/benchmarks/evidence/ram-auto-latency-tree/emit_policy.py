# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Emit Rust predicates from the two fitted decision trees."""

import argparse
import json
from pathlib import Path


HEADER = """/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

//! Fitted policy for filtered RAM HNSW AUTO queries.

use rqe_iterators::IteratorType;

pub(crate) fn supports(size: usize, k: usize, filter: IteratorType) -> bool {
    (1_000_000..=50_000_000).contains(&size)
        && matches!(k, 1 | 5 | 10 | 50 | 100)
        && matches!(filter, IteratorType::InvIdxTag | IteratorType::Not | IteratorType::NotOptimized | IteratorType::Intersect | IteratorType::Union)
}
"""

VALUES = {
    "size": "size", "dim": "dim", "k": "k", "ef": "ef",
    "estimate_bps": "((estimate as u64 * 10_000) / size as u64) as usize",
    "estimate_quarter_pct": "((estimate as u64 * 400) / size as u64) as usize",
    "estimate_ppm": "((estimate as u64 * 1_000_000) / size as u64) as usize",
    "is_union": "usize::from(filter == IteratorType::Union)",
    "is_intersect": "usize::from(filter == IteratorType::Intersect)",
}


def feature_names(tree, features):
    if "override" in tree:
        return set()
    return ({features[tree["feature"]]} | feature_names(tree["below"], features)
            | feature_names(tree["above"], features))


def expression(tree, features, indent=4):
    if "override" in tree:
        return str(tree["override"]).lower()
    name = features[tree["feature"]]
    subject = "batches" if name == "batches" else f"query.{name}"
    threshold = f"{tree['threshold']:,}".replace(",", "_")
    left, right = tree["below"], tree["above"]
    if "override" in left and "override" in right:
        comparison = "<=" if left["override"] else ">"
        return f"{subject} {comparison} {threshold}"
    pad = " " * indent
    if "override" in left or "override" in right:
        leaf, branch = (left, right) if "override" in left else (right, left)
        joins_with_or = leaf["override"]
        compare_below = (leaf is left) == joins_with_or
        comparison = "<=" if compare_below else ">"
        join = "||" if joins_with_or else "&&"
        inner = expression(branch, features, indent + 4)
        return f"{subject} {comparison} {threshold} {join} {{\n{pad}    {inner}\n{pad}}}"
    below = expression(left, features, indent + 4)
    above = expression(right, features, indent)
    tail = f"else {above}" if above.startswith("if ") else f"else {{\n{pad}    {expression(right, features, indent + 4)}\n{pad}}}"
    return f"if {subject} <= {threshold} {{\n{pad}    {below}\n{pad}}} {tail}"


def render(report):
    pre = report["pre"]
    mid = report["mid"]
    fields = sorted((feature_names(pre["tree"], pre["features"]) | feature_names(mid["tree"], mid["features"]) | {"dim"}) - {"batches"})
    members = "\n".join(f"    {name}: usize," for name in fields)
    values = "\n".join(f"            {name}," if VALUES[name] == name else f"            {name}: {VALUES[name]}," for name in fields)
    parameters = ("size", "dim", "k", "ef", "estimate", "filter")
    used = {"dim", "ef", "estimate"}
    used.update(parameter for parameter in parameters if any(parameter in VALUES[name] for name in fields))
    signature = ", ".join(
        f"{arg if arg in used else '_' + arg}: {'IteratorType' if arg == 'filter' else 'usize'}"
        for arg in parameters
    )
    early = expression(pre["tree"], pre["features"])
    middle = expression(mid["tree"], mid["features"], 4)
    pre_args = "query" if feature_names(pre["tree"], pre["features"]) else "_query"
    return HEADER + f"""
#[derive(Clone, Copy)]
pub(crate) struct QueryFeatures {{
{members}
}}

impl QueryFeatures {{
    pub(crate) fn new({signature}) -> Option<Self> {{
        if estimate == 0 || !matches!(dim, 128 | 256 | 512 | 1_024)
            || !matches!(ef, 8 | 16 | 32 | 64 | 128 | 256 | 512) {{
            return None;
        }}
        Some(Self {{
{values}
        }})
    }}
}}

/// Prefer starting in ADHOC_BF when stock AUTO would start in BATCHES.
pub(crate) fn prefer_adhoc({pre_args}: QueryFeatures) -> bool {{
    {early}
}}

/// Upper bound on the additional batches observed in the selected archived runs.
pub(crate) const MAX_EXTRA_BATCHES: usize = {mid["max_extra_batches"]};

/// Defer the first switch when the fitted tree prefers more batches.
pub(crate) fn keep_batches(query: QueryFeatures, batches: usize) -> bool {{
    // Mid-query comparisons covered 128D and 512D with 1–11 batches at the switch.
    if !matches!(query.dim, 128 | 512) || !(1..=11).contains(&batches) {{
        return false;
    }}
    {middle}
}}
"""


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("report", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.write_text(render(json.loads(args.report.read_text())))


if __name__ == "__main__":
    main()
