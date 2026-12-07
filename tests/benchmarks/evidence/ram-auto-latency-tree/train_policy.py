# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Fit cost-sensitive binary trees on the verified RAM benchmark archives."""

import argparse
from collections import defaultdict
from dataclasses import dataclass
import gzip
import json
import math
from pathlib import Path
from statistics import mean
import tarfile


OUTPUTS = Path(__file__).resolve().parents[2] / "outputs"
TARGET_SIZES = {10_000_000, 25_000_000}
PRE_FEATURES = ("size", "dim", "k", "ef", "estimate_quarter_pct", "is_union", "is_intersect")
MID_FEATURES = ("dim", "k", "ef", "estimate_ppm", "batches")
FLOOR = 0.75


@dataclass(frozen=True)
class Cell:
    key: tuple
    features: tuple
    stock_ms: float | None
    other_ms: float | None
    eligible: bool = True
    batches_to_complete: int | None = None

    @property
    def passes(self):
        return self.stock_ms is not None and self.other_ms is not None and self.stock_ms / self.other_ms > FLOOR


def measured_ms(runs, k=None):
    if len(runs) != 3 or any(run["status"] != "ok" or (k is not None and run.get("returned", k) != k) for run in runs):
        return None
    latency = mean(run["ms"] for run in runs)
    if not math.isfinite(latency) or latency <= 0:
        raise ValueError(f"Invalid mean latency {latency}")
    return latency


def key_for(row):
    return (row["n"], row["dim"], row["bias"], round(1000 * row["selectivity"]), row["form"], row["k"], row["ef_runtime"])


def estimated_count(row):
    """Mirror the benchmark's iterator estimate, including XOR expansion."""
    terms = row["term_and_overlap_counts"]
    n = row["n"]
    match row["form"]:
        case "single":
            return terms["a"]
        case "not":
            return n
        case "and2":
            return min(terms["c"], terms["d"])
        case "or2":
            return min(n, terms["e"] + terms["f"])
        case "xor2":
            return min(n, terms["g"] + terms["h"])
        case "xor3":
            counts = [terms[tag] for tag in "ijk"]
            return min(n, sum(counts) + min(counts))
        case _:
            raise ValueError(row["form"])


def prefer_stock_adhoc(size, estimate, k):
    """Stock VecSim branch for n >= 1M, dim >= 128, M=16 and one vector per doc."""
    fraction = estimate / size
    if fraction < 0.07:
        return k > 7 and fraction <= 0.03
    return k > 12 and fraction <= 0.17


def matrix_cells(archive):
    with tarfile.open(archive) as tar:
        for member in tar:
            if not member.name.endswith(".jsonl"):
                continue
            with tar.extractfile(member) as stream:
                rows = [json.loads(line) for line in stream]
            brute = {
                key_for(row)[:-1]: measured_ms(row["runs"], row["k"])
                for row in rows if row["policy"] == "ADHOC_BF"
            }
            for row in rows:
                if row["policy"] != "BATCHES":
                    continue
                key = key_for(row)
                n, dim, _, _, form, k, ef = key
                estimate = estimated_count(row)
                adhoc_ms = brute[key[:-1]]
                batch_ms = measured_ms(row["runs"], k)
                stock_adhoc = prefer_stock_adhoc(n, estimate, k)
                features = (n, dim, k, ef, estimate * 400 // n, int(form in {"or2", "xor2", "xor3"}), int(form == "and2"))
                yield Cell(key, features, adhoc_ms if stock_adhoc else batch_ms, batch_ms if stock_adhoc else adhoc_ms, not stock_adhoc)


def switch_cells(archive, scaled):
    """Use only logged runs sharing the same initial BATCHES policy."""
    alternate = "tree_cost_switch" if scaled else "tree_no_switch"
    with tarfile.open(archive) as tar:
        for member in tar:
            if not member.name.endswith(".jsonl"):
                continue
            with tar.extractfile(member) as stream:
                for line in stream:
                    row = json.loads(line)
                    profile = row["profiles"]
                    at_switch = profile.get("tree_existing_switch", {})
                    continuing = profile.get(alternate, {})
                    if row["initial_tree_policy"] != "BATCHES":
                        continue
                    if at_switch.get("mode") != "HYBRID_BATCHES_TO_ADHOC_BF" or continuing.get("mode") != "HYBRID_BATCHES":
                        continue
                    if scaled:
                        stock = profile.get("AUTO", {})
                        if stock.get("mode") != at_switch["mode"] or stock.get("batches") != at_switch.get("batches"):
                            continue
                    stock_ms = measured_ms(row["runs"]["tree_existing_switch"], row["k"])
                    if stock_ms is None:
                        continue
                    alt_ms = measured_ms(row["runs"][alternate], row["k"])
                    ppm = row["estimated_matches"] * 1_000_000 // row["n"]
                    features = (row["dim"], row["k"], row["ef_runtime"], ppm, at_switch["batches"])
                    yield Cell(key_for(row), features, stock_ms, alt_ms, batches_to_complete=continuing.get("batches"))


def leaf(rows, margin):
    stock = sum(row.stock_ms for row in rows)
    if all(row.passes for row in rows):
        alternative = sum(row.other_ms for row in rows)
        if alternative < stock * (1 - margin):
            return {"override": True}, alternative
    return {"override": False}, stock


def value_for_split(row):
    if row.other_ms is None:
        return -1.0
    benefit = 1.0 - row.other_ms / row.stock_ms
    return max(-1.0, benefit)


def fit(rows, max_depth, min_leaf, margin):
    """Split for safe savings, using CART latency regret to explore deeper branches."""
    targets = {row.key: value_for_split(row) for row in rows}
    safe = {row.key: row.passes for row in rows}
    savings = {row.key: row.stock_ms - row.other_ms if row.other_ms is not None else 0 for row in rows}

    def grow(samples, depth):
        action, cost = leaf(samples, margin)
        if depth >= max_depth or len(samples) < 2 * min_leaf:
            return action, cost
        n = len(samples)
        total = sum(targets[row.key] for row in samples)
        bad = sum(not safe[row.key] for row in samples)
        saved = sum(savings[row.key] for row in samples)
        stock = sum(row.stock_ms for row in samples)
        best = ((0, 1e-10), None)
        for feature, _ in enumerate(samples[0].features):
            ordered = sorted(samples, key=lambda row: row.features[feature])
            left_total = 0.0
            left_bad = 0
            left_saved = 0.0
            left_stock = 0.0
            for split, (left, right) in enumerate(zip(ordered, ordered[1:]), 1):
                left_total += targets[left.key]
                left_bad += not safe[left.key]
                left_saved += savings[left.key]
                left_stock += left.stock_ms
                if split < min_leaf or n - split < min_leaf or left.features[feature] == right.features[feature]:
                    continue
                left_gain = left_saved if not left_bad and left_saved > margin * left_stock else 0
                right_saved = saved - left_saved
                right_gain = right_saved if bad == left_bad and right_saved > margin * (stock - left_stock) else 0
                impurity = left_total**2 / split + (total - left_total)**2 / (n - split) - total**2 / n
                score = (round(left_gain + right_gain, 8), impurity)
                if score > best[0]:
                    threshold = (left.features[feature] + right.features[feature]) // 2
                    best = (score, (feature, threshold))
        if best[1] is None:
            return action, cost
        feature, threshold = best[1]
        below = [row for row in samples if row.features[feature] <= threshold]
        above = [row for row in samples if row.features[feature] > threshold]
        left, left_cost = grow(below, depth + 1)
        right, right_cost = grow(above, depth + 1)
        if left == right:
            return left, left_cost + right_cost
        if left_cost + right_cost >= cost:
            return action, cost
        return {"feature": feature, "threshold": threshold, "below": left, "above": right}, left_cost + right_cost

    return grow(rows, 0)[0]


def predict(tree, features):
    while "feature" in tree:
        tree = tree["below"] if features[tree["feature"]] <= tree["threshold"] else tree["above"]
    return tree["override"]


def evaluated(tree, cells):
    for cell in cells:
        override = cell.eligible and predict(tree, cell.features)
        yield cell, override, cell.other_ms if override else cell.stock_ms


def summarize(observations):
    observations = list(observations)
    stock, alternative = [], []
    failures, overrides, timed_out = 0, 0, 0
    worst = None
    for cell, override, candidate in observations:
        overrides += override
        if cell.stock_ms is None or candidate is None:
            timed_out += 1
            failures += cell.stock_ms is not None and candidate is None
            continue
        speedup = cell.stock_ms / candidate
        failures += speedup <= FLOOR
        worst = speedup if worst is None else min(worst, speedup)
        stock.append(cell.stock_ms)
        alternative.append(candidate)
    return {
        "cells": len(observations), "overrides": overrides, "comparable": len(stock),
        "censored": timed_out, "floor_misses": failures, "worst": worst,
        "stock_mean_ms": mean(stock) if stock else None,
        "candidate_mean_ms": mean(alternative) if stock else None,
        "mean_change_pct": 100 * (sum(alternative) / sum(stock) - 1) if stock else None,
        "saved_ms": sum(stock) - sum(alternative),
    }


def fit_grouped(train, groups, candidates):
    """Select depth and minimum leaf support from complete held-out groups."""
    evaluations = []
    for depth, min_leaf, margin in candidates:
        scores = []
        for set_group in set(groups):
            training = [row for row, group in zip(train, groups) if group != set_group]
            test = [row for row, group in zip(train, groups) if group == set_group]
            model = fit(training, depth, min_leaf, margin)
            scores.extend(evaluated(model, test))
        summary = summarize(scores)
        evaluations.append({"params": [depth, min_leaf, margin], **summary})
    best = min(evaluations, key=lambda row: (row["floor_misses"], -row["saved_ms"], row["params"][0]))
    model = fit(train, *best["params"])
    return model, best, evaluations


def dump_observations(path, observations):
    with gzip.open(path, "wt", encoding="utf-8") as stream:
        for cell, override, candidate in observations:
            n, dim, bias, width, form, k, ef = cell.key
            ratio = cell.stock_ms / candidate if cell.stock_ms is not None and candidate is not None else None
            row = dict(n=n, dim=dim, bias=bias, width=width, form=form, k=k, ef_runtime=ef,
                       stock_proxy_ms=cell.stock_ms, candidate_proxy_ms=candidate, ratio=ratio,
                       floor_pass=ratio > FLOOR if ratio is not None else None, override=override)
            if cell.batches_to_complete is not None:
                row.update(batches_at_stock_switch=cell.features[-1], batches_to_complete=cell.batches_to_complete)
            stream.write(json.dumps(row, separators=(",", ":")) + "\n")


def extra_batch_limit(tree, rows):
    extra = [row.batches_to_complete - row.features[-1] for row in rows if predict(tree, row.features)]
    return max(extra, default=0)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--archives", type=Path, default=OUTPUTS)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--fit-target-sizes", action="store_true")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    matrix = list(matrix_cells(args.archives / "ram-benchmark-verified.tar.gz"))
    mid = list(switch_cells(args.archives / "ram-mid-query-switch-evidence.tar.gz", scaled=False))
    mid_scaled = list(switch_cells(args.archives / "ram-switch-scale-128-evidence.tar.gz", scaled=True))
    assert len(matrix) == len({row.key for row in matrix}) == 70_560
    train = [row for row in matrix if row.key[0] not in TARGET_SIZES and row.eligible and row.stock_ms is not None]
    targets = [row for row in matrix if row.key[0] in TARGET_SIZES]
    assert len(targets) == 35_280
    pre_tree, pre_cv, pre_search = fit_grouped(
        train, [row.key[1] for row in train],
        [(depth, support, 0.03) for depth in (4, 8, 12, 16) for support in (8, 24, 64)],
    )
    pre_holdout = summarize(evaluated(pre_tree, targets))
    if args.fit_target_sizes:
        train = [row for row in matrix if row.eligible and row.stock_ms is not None]
        depth, support, margin = pre_cv["params"]
        pre_tree = fit(train, depth, support, margin)
    mid_tree, mid_cv, mid_search = fit_grouped(
        mid, [row.key[2] for row in mid],
        [(depth, support, margin) for depth in (2, 4, 6) for support in (2, 3, 4) for margin in (0.03, 0.10)],
    )
    by_shape = defaultdict(list)
    for observation in evaluated(pre_tree, targets):
        cell = observation[0]
        by_shape[f"{cell.key[0]}x{cell.key[1]}"].append(observation)
    report = {
        "pre": {
            "features": PRE_FEATURES, "tree": pre_tree, "train": summarize(evaluated(pre_tree, train)),
            "cv": pre_cv, "search": pre_search, "target": summarize(evaluated(pre_tree, targets)),
            "first_size_holdout": pre_holdout, "target_used_for_fit": args.fit_target_sizes,
            "target_by_shape": {shape: summarize(rows) for shape, rows in sorted(by_shape.items())},
        },
        "mid": {
            "features": MID_FEATURES, "tree": mid_tree, "train": summarize(evaluated(mid_tree, mid)),
            "cv": mid_cv, "search": mid_search, "target": summarize(evaluated(mid_tree, mid_scaled)),
            "max_extra_batches": extra_batch_limit(mid_tree, mid),
        },
    }
    with (args.output / "decision-tree-fit.json").open("w") as stream:
        json.dump(report, stream, indent=2)
        stream.write("\n")
    dump_observations(args.output / "pre-query-proxy-cells.jsonl.gz", evaluated(pre_tree, targets))
    dump_observations(args.output / "mid-query-archived-pairs.jsonl.gz", evaluated(mid_tree, mid + mid_scaled))
    for stage, results in report.items():
        for split in ("train", "cv", "target"):
            print(stage, split, json.dumps(results[split]))


if __name__ == "__main__":
    main()
