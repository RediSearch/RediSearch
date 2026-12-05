# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Fit the RAM HNSW initial tree and brute-force cost model from paired timings."""

import argparse
from collections import defaultdict
import csv
from dataclasses import dataclass
import gzip
import json
import math
from pathlib import Path
from statistics import mean, median

import numpy as np


POLICIES = ("ADHOC_BF", "BATCHES")
EF_VALUES = (8, 16, 32, 64, 128, 256, 512)
ACTIONS = {("ADHOC_BF", None), *(("BATCHES", ef) for ef in EF_VALUES)}
FEATURES = ("estimated_matches", "estimated_fraction")
ROOTS = {"single": "Tag", "not": "Not", "and2": "Intersect",
         "or2": "Union", "xor2": "Union", "xor3": "Union"}
TIMEOUT_MS = 30_000
MIN_LEAF_CASES = 48 * len(EF_VALUES)


@dataclass(frozen=True)
class Sample:
    estimated_matches: int
    charged_ms: tuple[float, ...]


def load_groups(path):
    groups = defaultdict(dict)
    stream = gzip.open(path, "rt", newline="") if path.suffix == ".gz" else path.open(newline="")
    with stream:
        for row in csv.DictReader(stream):
            n, dim, k = (int(row[key]) for key in ("n", "dim", "k"))
            fraction = float(row["selectivity"])
            estimate = int(row["estimated_matches"])
            case = (n, dim, row["favor"], fraction, row["form"], k)
            policy = row["policy"]
            action = (policy, int(row["ef_runtime"]) if row["ef_runtime"] else None)
            if (not (0 < n and 0 < dim and 0 < k <= n and 0 < fraction <= 1 and 0 <= estimate <= n)
                    or row["form"] not in ROOTS or action not in ACTIONS or action in groups[case]):
                raise ValueError(f"Invalid or duplicate measurement for {case} / {action}")
            elapsed = tuple(float(row[f"ms_{i}"]) for i in (1, 2, 3))
            statuses = tuple(row[f"status_{i}"] for i in (1, 2, 3))
            if (any(not math.isfinite(ms) or ms <= 0 for ms in elapsed)
                    or set(statuses) - {"ok", "timeout", "socket_timeout", "incomplete"}):
                raise ValueError(f"Invalid trial for {case} / {action}")
            if policy == "ADHOC_BF" and any(status != "ok" for status in statuses):
                raise ValueError(f"Brute-force calibration requires successful trials for {case}")
            charged = tuple(ms if status == "ok" else max(TIMEOUT_MS, ms)
                            for ms, status in zip(elapsed, statuses, strict=True))
            groups[case][action] = Sample(estimate, charged)
    if not groups:
        raise ValueError("No training measurements")
    for case, group in groups.items():
        if group.keys() != ACTIONS or len({sample.estimated_matches for sample in group.values()}) != 1:
            raise ValueError(f"Missing action or inconsistent planner estimate for {case}")
    return groups


def route(node, values):
    while "policy" not in node:
        feature = FEATURES.index(node["feature"])
        node = node["le"] if values[feature] <= node["threshold"] else node["gt"]
    return POLICIES.index(node["policy"])


def fit_tree(values, costs, indices, depth):
    difference = costs[:, 1] - costs[:, 0]

    def fit_node(ids, height):
        count = len(ids)
        delta = float(difference[ids].sum())
        leaf = {"policy": POLICIES[int(delta < 0)], "training_cases": count}
        leaf_score = min(0.0, delta)
        if height == 0 or count < 2 * MIN_LEAF_CASES:
            return leaf, leaf_score

        min_gain = max(0.5, count * 0.001)
        best_score, best_separation = leaf_score, 0.0
        split, lookahead = None, None
        for column in range(values.shape[1]):
            ordered = ids[np.argsort(values[ids, column], kind="stable")]
            feature = values[ordered, column]
            cuts = np.flatnonzero(feature[1:] != feature[:-1]) + 1
            cuts = cuts[(cuts >= MIN_LEAF_CASES) & (count - cuts >= MIN_LEAF_CASES)]
            if not len(cuts):
                continue
            partial = np.cumsum(difference[ordered])[cuts - 1]
            scores = np.minimum(partial, 0.0) + np.minimum(delta - partial, 0.0)
            offset = int(np.argmin(scores))
            if scores[offset] < best_score - min_gain:
                split = (column, ordered, feature, int(cuts[offset]))
                best_score = float(scores[offset])
            if height > 1:
                # Try a separating feature when either side still prefers the same policy.
                separation = partial**2 / cuts + (delta - partial)**2 / (count - cuts) - delta**2 / count
                offset = int(np.argmax(separation))
                if separation[offset] > best_separation:
                    lookahead = (column, ordered, feature, int(cuts[offset]))
                    best_separation = float(separation[offset])

        candidate = split if split is not None else lookahead
        if candidate is None:
            return leaf, leaf_score
        column, ordered, feature, cut = candidate
        left, left_score = fit_node(ordered[:cut], height - 1)
        right, right_score = fit_node(ordered[cut:], height - 1)
        if left_score + right_score >= leaf_score - min_gain:
            return leaf, leaf_score
        threshold = float((feature[cut - 1] + feature[cut]) / 2)
        return {"feature": FEATURES[column], "threshold": threshold, "le": left, "gt": right}, left_score + right_score

    return fit_node(indices, depth)[0]


def holdout_mean(values, costs, indices, folds, depth):
    choices = np.empty(len(indices), dtype=int)
    for fold in folds.values():
        test = np.asarray(fold)
        tree = fit_tree(values, costs, np.setdiff1d(indices, test), depth)
        choices[test] = [route(tree, values[i]) for i in test]
    return float(costs[indices, choices].mean())


def train_initial(groups):
    values, costs = [], []
    by_shape, by_size = defaultdict(list), defaultdict(list)
    for (n, dim, *_), group in groups.items():
        bf = group["ADHOC_BF", None]
        for ef in EF_VALUES:
            by_shape[n, dim].append(len(values))
            by_size[n].append(len(values))
            values.append((bf.estimated_matches, bf.estimated_matches / n))
            costs.append((mean(bf.charged_ms), mean(group["BATCHES", ef].charged_ms)))
    if len(by_size) < 2:
        raise ValueError("Include at least two index sizes for the leave-one-size-out check")
    values, costs = np.asarray(values), np.asarray(costs)
    indices = np.arange(len(values))
    holdouts = {d: holdout_mean(values, costs, indices, by_shape, d) for d in (1, 2, 3, 4)}
    lowest_latency = min(holdouts.values())
    depth = min(d for d, latency in holdouts.items() if latency <= lowest_latency * 1.01)
    return {
        "training_shapes": sorted(by_shape),
        "paired_training_cases": len(indices),
        "timeout_ms": TIMEOUT_MS,
        "features": FEATURES,
        "max_depth": depth,
        "leave_one_shape_out_mean_ms_by_depth": holdouts,
        "leave_one_size_out_mean_ms": holdout_mean(values, costs, indices, by_size, depth),
        "tree": fit_tree(values, costs, indices, depth),
    }


def robust_log_fit(x, y):
    coefficients = np.linalg.lstsq(x, y, rcond=None)[0]
    for _ in range(12):
        residual = y - x @ coefficients
        scale = max(0.1, np.median(np.abs(residual)) * 1.4826)
        weight = np.sqrt(np.minimum(1.0, 1.5 * scale / np.maximum(1e-9, np.abs(residual))))
        coefficients = np.linalg.lstsq(x * weight[:, None], y * weight, rcond=None)[0]
    return coefficients


def train_brute_force(groups):
    by_root = defaultdict(list)
    for (n, dim, _, fraction, form, k), group in groups.items():
        bf = group["ADHOC_BF", None]
        x = (1, math.log(n / 1_000_000), math.log(dim / 128), math.log(fraction), math.log(k))
        by_root[ROOTS[form]].append((x, math.log(median(bf.charged_ms)), (n, dim)))
    report = {}
    for kind in ("Tag", "Not", "Intersect", "Union"):
        rows = by_root[kind]
        if not rows:
            raise ValueError(f"Missing brute-force observations for {kind}")
        x = np.asarray([row[0] for row in rows])
        y = np.asarray([row[1] for row in rows])
        if np.linalg.matrix_rank(x) != x.shape[1]:
            raise ValueError(f"Measurements for {kind} do not identify all five coefficients")
        ratios = []
        for shape in sorted({row[2] for row in rows}):
            test = np.asarray([row[2] == shape for row in rows])
            coefficients = robust_log_fit(x[~test], y[~test])
            ratios.extend(np.exp(x[test] @ coefficients - y[test]))
        report[kind] = {
            "coefficients": robust_log_fit(x, y).tolist(),
            "source_query_groups": len(rows),
            "held_out_estimate_divided_by_measured_quantiles": np.quantile(ratios, (0.1, 0.5, 0.9)).tolist(),
        }
    return {
        "features": ["intercept", "log(n/1M)", "log(dim/128)", "log(actual_filter_fraction)", "log(k)"],
        "target": "log median ADHOC_BF latency in milliseconds",
        "fit": "Huber-weighted least squares",
        "by_iterator": report,
    }


def rust_rules(node, indent="    "):
    if "policy" in node:
        variant = "BruteForce" if node["policy"] == "ADHOC_BF" else "Batches"
        return [f"{indent}Start::{variant}"]
    threshold = node["threshold"]
    if node["feature"] == "estimated_fraction":
        condition = f"estimated_matches as f64 / n as f64 <= {threshold!r}"
    else:
        condition = f"estimated_matches <= {math.floor(threshold)}"
    return [f"{indent}if {condition} {{", *rust_rules(node["le"], indent + "    "),
            f"{indent}}} else {{", *rust_rules(node["gt"], indent + "    "), f"{indent}}}"]


def rust_source(tree, calibration):
    lines = [
        "/*",
        " * Copyright (c) 2006-Present, Redis Ltd.",
        " * All rights reserved.",
        " *",
        " * Licensed under your choice of the Redis Source Available License 2.0",
        " * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the",
        " * GNU Affero General Public License v3 (AGPLv3).",
        "*/",
        "",
        "//! Coefficients and initial policy exported from the in-memory latency matrix.",
        "",
        "use super::{FilterKind, Start};",
        "",
        "pub(super) fn initial(n: usize, estimated_matches: usize) -> Start {",
        *rust_rules(tree), "}", "",
        "pub(super) fn brute_force_coefficients(kind: FilterKind) -> [f64; 5] {",
        "    match kind {",
    ]
    for kind, fit in calibration["by_iterator"].items():
        lines.append(f"        FilterKind::{kind} => [")
        lines.extend(f"            {coefficient:.10f}," for coefficient in fit["coefficients"])
        lines.append("        ],")
    lines.extend(("    }", "}", ""))
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--training", type=Path, default=Path(__file__).with_name("training-samples.csv.gz"))
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    groups = load_groups(args.training)
    tree = train_initial(groups)
    calibration = train_brute_force(groups)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    for filename, value in (("tree.json", tree), ("calibration.json", calibration)):
        (args.output_dir / filename).write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")
    (args.output_dir / "calibration.rs").write_text(rust_source(tree["tree"], calibration))
    print(f"Depth {tree['max_depth']} fitted on {tree['paired_training_cases']:,} paired cases")


if __name__ == "__main__":
    main()
