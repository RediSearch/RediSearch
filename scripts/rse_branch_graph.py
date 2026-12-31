#!/usr/bin/env python3
"""Draw the history of an -rse release branch as an SVG picture.

The script reads commits with git only and prints the SVG to stdout: one column
for each first-parent commit of the release branch, with the master commit it
comes from above it.
Example of the result: https://github.com/RediSearch/RediSearch/pull/12959

Each first-parent commit of the release branch gets one kind:
  Branch out  its tree equals the tree of a master commit, except src/version.h
  Backport    its subject equals the subject of a master commit, without the
              "[<branch>] " prefix and the "(#N)" suffix
  Other       neither

Run:
  git fetch origin master <release>
  scripts/rse_branch_graph.py . --release origin/<release> > graph.svg

For an open PR that changes the release branch, add
  --head <PR head ref> --head-label "PR <N>"
The picture then shows that head as the new head of the release branch.

Before you use the picture, examine stderr. Each line "no master commit found"
goes with a column of kind Other:
  - The script searches only the last --master-depth commits of master. If the
    original is older, increase --master-depth or decrease --last.
  - If the kind stays Other, the commit is only on the release branch. Report it.

The gh CLI cannot upload a picture. Give the SVG file to a person, who drags it
into the PR description in the web editor. Do not commit the SVG file.
"""

import argparse
import hashlib
import os
import re
import subprocess
import sys
from xml.sax.saxutils import escape

VERSION_FILE = "src/version.h"

WIDTH, HEIGHT = 680, 440
NEW_HEAD = "new head"
NEW_HEAD_COLORS = ("#085041", "#5DCAA5")
LEFT, RIGHT = 130, 610
MASTER_Y, RELEASE_Y = 80, 250
# kind -> (node fill, node stroke, link stroke, link dash, legend text)
KINDS = {
    "Branch out": ("#3C3489", "#AFA9EC", "#7F77DD", "", f"the release tree becomes master at that commit, plus {VERSION_FILE}"),
    "Backport": ("#633806", "#EF9F27", "#BA7517", "4 4", "one master commit, applied on the release branch"),
    "Other": ("#444441", "#B4B2A9", None, "", "no matching master commit"),
}
# The picture has its own background, so it reads the same on a light and a dark page.
STYLE = """
  .bg { fill: #1f1e1d; }
  text { font: 12px -apple-system, 'Segoe UI', Helvetica, Arial, sans-serif; fill: #c4c1b9; }
  .b { font-size: 14px; font-weight: 600; fill: #f1efe8; }
  .lane { stroke: #888780; stroke-width: 1.5; }
  .m { fill: #444441; stroke: #888780; }
"""


def git(repo, *args):
    return subprocess.run(
        ["git", "-C", repo, *args], check=True, capture_output=True, text=True
    ).stdout


def first_parent_log(repo, rev, count):
    """(hash, subject) of the first-parent commits of rev, oldest first."""
    # --end-of-options: git must not read a ref from the command line as an option.
    out = git(repo, "log", "--first-parent", f"-n{count}", "--format=%H%x09%s", "--end-of-options", rev)
    return [tuple(line.split("\t", 1)) for line in out.splitlines()][::-1]


def tree_without_version_file(repo, commit):
    """Hash of the tree of commit, with VERSION_FILE left out."""
    version_dir = os.path.dirname(VERSION_FILE)
    top = [
        line
        for line in git(repo, "ls-tree", commit).splitlines()
        if not line.endswith("\t" + version_dir)
    ]
    inner = [
        line
        for line in git(repo, "ls-tree", commit, version_dir + "/").splitlines()
        if not line.endswith("\t" + VERSION_FILE)
    ]
    return hashlib.sha256("\n".join(top + inner).encode()).hexdigest()


def bare_subject(subject):
    subject = re.sub(r"^\[[^\]]*-rse\]\s*", "", subject)
    return re.sub(r"\s*\(#\d+\)$", "", subject)


def pr_number(subject):
    match = re.search(r"\(#(\d+)\)$", subject)
    return f"PR {match.group(1)}" if match else None


def text(x, y, content, bold=False, anchor="middle"):
    css = ' class="b"' if bold else ""
    return f'<text x="{x}" y="{y}" text-anchor="{anchor}"{css}>{escape(content)}</text>'


def render(master_name, release_name, release, tip, position):
    """One column per release commit, with its master commit above it."""
    sources = [entry["source"] for entry in release if entry["source"]]
    tip_has_column = not sources or sources[-1] != tip
    columns = len(release) + tip_has_column
    step = (RIGHT - LEFT) / max(columns - 1, 1)
    xs = [round(LEFT + index * step) for index in range(columns)]
    master_nodes = [(xs[i], e["source"]) for i, e in enumerate(release) if e["source"]]
    if tip_has_column:
        master_nodes.append((xs[-1], tip))

    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {HEIGHT}" width="{WIDTH}" role="img">',
        f"<title>{escape(release_name)} history</title>",
        f"<style>{STYLE}</style>",
        f'<rect class="bg" width="{WIDTH}" height="{HEIGHT}" rx="8"/>',
        "<defs>",
    ]
    for kind, (_, _, link, _, _) in KINDS.items():
        if link:
            out.append(
                f'<marker id="head-{kind.split()[0]}" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" '
                f'markerHeight="6" orient="auto"><path d="M2 1L8 5L2 9" fill="none" stroke="{link}" '
                'stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"/></marker>'
            )
    out.append("</defs>")
    out.append(text(40, MASTER_Y + 5, master_name, bold=True, anchor="start"))
    out.append(text(40, RELEASE_Y + 5, release_name, bold=True, anchor="start"))
    out.append(f'<line class="lane" x1="{master_nodes[0][0]}" y1="{MASTER_Y}" x2="{master_nodes[-1][0]}" y2="{MASTER_Y}"/>')
    out.append(f'<line class="lane" x1="{xs[0]}" y1="{RELEASE_Y}" x2="{xs[len(release) - 1]}" y2="{RELEASE_Y}"/>')

    for (x1, older), (x2, newer) in zip(master_nodes, master_nodes[1:]):
        count = position[newer] - position[older]
        label = f"{count} commits" if x2 - x1 >= 110 else str(count)
        out.append(text((x1 + x2) // 2, MASTER_Y + 22, label))
    for x, commit in master_nodes:
        out.append(f'<circle class="m" cx="{x}" cy="{MASTER_Y}" r="8"/>')
        out.append(text(x, MASTER_Y - 22, commit[:9]))
        if commit == tip:
            out.append(text(x, MASTER_Y - 38, f"{master_name} tip"))

    for x, entry in zip(xs, release):
        fill, stroke, link, dash, _ = KINDS[entry["kind"]]
        if entry["source"]:
            dashes = f' stroke-dasharray="{dash}"' if dash else ""
            out.append(
                f'<line x1="{x}" y1="{MASTER_Y + 10}" x2="{x}" y2="{RELEASE_Y - 12}" stroke="{link}" '
                f'stroke-width="1.5"{dashes} marker-end="url(#head-{entry["kind"].split()[0]})"/>'
            )
        if entry["note"] == NEW_HEAD:
            fill, stroke = NEW_HEAD_COLORS
        width = 2.5 if entry["note"] else 1
        out.append(f'<circle cx="{x}" cy="{RELEASE_Y}" r="8" fill="{fill}" stroke="{stroke}" stroke-width="{width}"/>')
        out.append(text(x, RELEASE_Y + 30, entry["kind"], bold=True))
        details = [entry["pr"], entry["commit"] and entry["commit"][:9], entry["note"]]
        for row, detail in enumerate(d for d in details if d):
            out.append(text(x, RELEASE_Y + 48 + 16 * row, detail))

    legend = [
        (*KINDS[kind][:2], f"{kind}: {KINDS[kind][4]}")
        for kind in KINDS
        if any(entry["kind"] == kind for entry in release)
    ]
    if any(entry["note"] == NEW_HEAD for entry in release):
        legend.append((*NEW_HEAD_COLORS, "Merge commit of this PR: the new head of the release branch"))
    for row, (fill, stroke, label) in enumerate(legend):
        y = HEIGHT - 48 + 24 * row - 24 * (len(legend) - 2)
        out.append(f'<circle cx="48" cy="{y - 4}" r="6" fill="{fill}" stroke="{stroke}"/>')
        out.append(text(62, y, label, anchor="start"))
    out.append("</svg>")
    return "\n".join(out)


def main():
    # --help prints the full instructions, so a reader does not have to open the file.
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("repo", help="path of the clone to read")
    parser.add_argument("--release", default="origin/8.10-rse", help="release branch (default: %(default)s)")
    parser.add_argument("--master", default="origin/master", help="branch the release branch comes from (default: %(default)s)")
    parser.add_argument("--last", type=int, default=3, help="release commits to show (default: %(default)s)")
    parser.add_argument("--head", help="open PR head, shown as the new head")
    parser.add_argument("--head-label", default="this PR", help="text below the new head (default: %(default)s)")
    parser.add_argument("--master-depth", type=int, default=400, help="master commits to search (default: %(default)s)")
    args = parser.parse_args()

    master = first_parent_log(args.repo, args.master, args.master_depth)
    position = {commit: index for index, (commit, _) in enumerate(master)}
    # Later entries win, so a match is the newest master commit.
    by_tree = {tree_without_version_file(args.repo, c): c for c, _ in master}
    by_subject = {bare_subject(subject): c for c, subject in master}

    release = [
        {"commit": c, "pr": pr_number(s), "subject": s, "note": None}
        for c, s in first_parent_log(args.repo, args.release, args.last)
    ]
    release[-1]["note"] = "previous head" if args.head else "head"
    if args.head:
        head = git(args.repo, "rev-parse", "--verify", "--end-of-options", args.head).strip()
        subject = git(args.repo, "log", "-1", "--format=%s", head).strip()
        release.append(
            {"commit": None, "pr": args.head_label, "subject": subject, "note": NEW_HEAD, "tree_of": head}
        )

    for entry in release:
        tree_of = entry.get("tree_of", entry["commit"])
        source = by_tree.get(tree_without_version_file(args.repo, tree_of))
        entry["kind"] = "Branch out"
        if source is None:
            source = by_subject.get(bare_subject(entry["subject"]))
            entry["kind"] = "Backport" if source else "Other"
        entry["source"] = source
        if source is None:
            print(f"no master commit found for {tree_of[:9]}: {entry['subject']}", file=sys.stderr)

    sources = [entry["source"] for entry in release if entry["source"]]
    if any(position[a] >= position[b] for a, b in zip(sources, sources[1:])):
        sys.exit("the master commits are not in order along the release branch; this layout cannot draw that")

    print(render(args.master.split("/")[-1], args.release.split("/")[-1], release, master[-1][0], position))


if __name__ == "__main__":
    main()
