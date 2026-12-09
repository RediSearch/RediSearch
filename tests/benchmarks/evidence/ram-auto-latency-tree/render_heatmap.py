# Copyright (c) 2006-Present, Redis Ltd.
# All rights reserved.
#
# Licensed under your choice of the Redis Source Available License 2.0
# (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
# GNU Affero General Public License v3 (AGPLv3).

"""Render every 10M and 25M cell from the archived forced-policy calibration."""

import argparse
import gzip
import json
import math
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont


FORMS = (("single", "Single term"), ("not", "NOT"), ("and2", "AND · 2"), ("or2", "OR · 2"), ("xor2", "XOR · 2"), ("xor3", "XOR · 3"))
BIASES = ("near", "far", "independent")
WIDTHS = (1, 10, 100, 250, 500, 900, 990)
KS = (1, 5, 10, 50, 100)
EFS = (8, 16, 32, 64, 128, 256, 512)
SIZES = (10_000_000, 25_000_000)
DIMS = (128, 256, 512, 1024)
BACKGROUND = (247, 249, 251)
INK = (26, 37, 53)
MUTED = (68, 82, 102)
BASELINE = (224, 230, 237)
UNKNOWN = (109, 121, 138)
FAIL = (168, 25, 55)


def number(value):
    return format(value, ",")


def mix(left, right, weight):
    return tuple(round(a + (b - a) * weight) for a, b in zip(left, right))


def color(row):
    speed = row["ratio"]
    if speed is None:
        return UNKNOWN
    if speed <= 0.75:
        return FAIL
    if not row["override"]:
        return BASELINE
    if speed < 1:
        return mix((249, 231, 197), (191, 99, 32), (1 - speed) / 0.25)
    return mix((197, 226, 236), (14, 100, 120), min(1, math.log2(speed) / 2))


def render(results, cells, out):
    img = Image.new("RGB", (2040, 2078), BACKGROUND)
    d = ImageDraw.Draw(img)
    fonts = Path("/usr/share/fonts/truetype/dejavu")

    def label(at, value, size, *, bold=False, fill=INK, anchor=None):
        filename = "DejaVuSans-Bold.ttf" if bold else "DejaVuSans.ttf"
        font = ImageFont.truetype(str(fonts / filename), size)
        d.text(at, value, font=font, fill=fill, anchor=anchor)

    pre = results["pre"]
    stats = pre["target"]
    label((42, 26), "RAM filtered vector search · Learned pre-query tree", 42, bold=True)
    label((44, 84), "Archived forced-policy comparison · 10M and 25M · 35,280 cells", 26, fill=MUTED)
    subtitle = (
        f"Mean proxy latency  {stats['stock_mean_ms']:,.2f} → {stats['candidate_mean_ms']:,.2f} ms  "
        f"({stats['mean_change_pct']:+.2f}%)  ·  {number(stats['comparable'])} comparable  ·  "
        f"{number(stats['floor_misses'])} at or below 0.75×"
    )
    label((44, 126), subtitle, 24, bold=True)
    label((44, 170), "These cells were used to fit the tree. The paired old vs. new AUTO replay is pending.", 23, fill=MUTED)

    legend = [
        (BASELINE, "Stock route"), ((52, 133, 155), "Override faster"), ((207, 126, 57), "Override slower"),
        (FAIL, "≤0.75×"), (UNKNOWN, "Unscored timeout"),
    ]
    for x, (swatch, title) in zip((44, 280, 571, 858, 1058), legend):
        d.rounded_rectangle((x, 222, x + 22, 244), radius=3, fill=swatch)
        label((x + 30, 221), title, 19)

    for size_idx, n in enumerate(SIZES):
        top = 301 + 872 * size_idx
        label((44, top - 21), f"{n // 1_000_000}M", 34, bold=True)
        for dim_idx, dim in enumerate(DIMS):
            x0 = 243 + 440 * dim_idx
            shape = pre["target_by_shape"][f"{n}x{dim}"]
            label((x0, top - 22), f"{dim}D", 26, bold=True)
            panel = f"{shape['mean_change_pct']:+.2f}% mean  ·  {shape['floor_misses']} floor misses"
            label((x0, top + 14), panel, 16, fill=MUTED)
            for k_idx, k in enumerate(KS):
                label((x0 + k_idx * 83 + 37, top + 45), f"K={k}", 16, bold=True, anchor="mt")
                for ef_idx, ef in enumerate(EFS):
                    px = x0 + k_idx * 83 + ef_idx * 11
                    label((px + 4, top + 69), str(ef), 9, fill=MUTED, anchor="mt")
            for form_idx, (form, form_label) in enumerate(FORMS):
                form_top = top + 88 + form_idx * 122
                if dim_idx == 0:
                    label((44, form_top + 44), form_label, 17, bold=True)
                for bias_idx, bias in enumerate(BIASES):
                    bias_top = form_top + bias_idx * 38
                    if dim_idx == 0:
                        label((169, bias_top + 14), "indep." if bias == "independent" else bias, 15, fill=MUTED)
                    for width_idx, width in enumerate(WIDTHS):
                        py = bias_top + width_idx * 5
                        for k_idx, k in enumerate(KS):
                            for ef_idx, ef in enumerate(EFS):
                                px = x0 + k_idx * 83 + ef_idx * 11
                                row = cells[n, dim, form, bias, width, k, ef]
                                d.rectangle((px, py, px + 9, py + 3), fill=color(row))

    label((44, 2034), "Within each filter preference, rows run from 0.1% to 99% selectivity. Columns show EF_RUNTIME within each K.", 19, fill=MUTED)
    img.save(out, optimize=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("fit_dir", type=Path)
    parser.add_argument("out", type=Path)
    args = parser.parse_args()
    results = json.loads((args.fit_dir / "decision-tree-fit.json").read_text())
    with gzip.open(args.fit_dir / "pre-query-proxy-cells.jsonl.gz", "rt") as stream:
        rows = [json.loads(line) for line in stream]
    cells = {(r["n"], r["dim"], r["form"], r["bias"], r["width"], r["k"], r["ef_runtime"]): r for r in rows}
    assert len(cells) == len(rows) == 35_280
    render(results, cells, args.out)


if __name__ == "__main__":
    main()
