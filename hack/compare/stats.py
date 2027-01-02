#!/usr/bin/env python3
"""docs/stats-light.png and docs/stats-dark.png: kib's measured lead, as percentages, for the README.

Every number is read from docs/compare-50-pods.md (medians of GitHub's benchmark workflow, made by
hack/compare/runs.py): none is typed here. Each percentage is against the BEST of the other distributions on that row
(k3s, k0s, MicroK8s, kubeadm, kind), rounded down, so it never says more than was measured. The
row where kib is not ahead (install time) is shown as well, as it is.

Needs only python3 and ffmpeg built with librsvg (Debian's is), as gif.py.
Usage: hack/compare/stats.py [docs/compare-50-pods.md] [docs]
"""
import math, os, re, shutil, subprocess, sys, tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SRC = sys.argv[1] if len(sys.argv) > 1 else os.path.join(ROOT, "docs", "compare-50-pods.md")
OUT = sys.argv[2] if len(sys.argv) > 2 else os.path.join(ROOT, "docs")

# (row of compare-50-pods.md, what kib does better, unit for the detail line)
ROWS = [
    ("Memory at rest, fresh: PSS of its processes (MiB)", "less memory at rest", "MiB"),
    ("CPU at rest, fresh (100% = one vCPU) (%)", "less CPU at rest", "% of a vCPU"),
    ("Start to a Ready node (s)", "less time to Ready", "s"),
    ("50 real pods: all Running, their image pulled (s)", "less time, 50 pods", "s to Running"),
    ("50 real pods: CPU used, machine (CPU·s)", "less CPU, 50 pods", "CPU·s"),
    ("Memory with 50 pods running: PSS of its processes (MiB)", "less memory, 50 pods", "MiB"),
    ("Disk used by the install (MiB)", "less disk", "MiB"),
]
NAMES = {"microk8s": "MicroK8s"}
LOSS = ("Install, download included (s)", "s")
CONFORMANCE = re.compile(r"conformance: \*\*(\d+) of (\d+)\*\* tests")


def table(text):
    head = None
    rows = {}
    for line in text.splitlines():
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if line.startswith("| |") and "kib" in cells:
            head = cells[1:]
            continue
        if head and line.startswith("| ") and not line.startswith("|---") and len(cells) == len(head) + 1:
            rows.setdefault(cells[0], dict(zip(head, cells[1:])))
    return rows


def num(s):
    try:
        return float(s.replace(",", ""))
    except ValueError:
        return None


def main():
    text = open(SRC).read()
    rows = table(text)
    readme = open(os.path.join(ROOT, "README.md")).read()
    conf = CONFORMANCE.search(readme)
    if not conf:
        sys.exit("stats.py: the README's conformance line (**N of M** tests) is not found")
    version = re.search(r"Versions: kib ([0-9.]+)", text)
    machine = re.search(r"a machine GitHub lends \(([^)]*)\)", text)
    tiles = []
    for name, what, unit in ROWS:
        r = rows.get(name) or sys.exit(f"stats.py: no row {name!r} in {SRC}")
        kib = num(r["kib"])
        others = {k: num(v) for k, v in r.items() if k != "kib" and num(v) is not None}
        best = min(others, key=others.get)
        pct = math.floor((1 - kib / others[best]) * 100)
        tiles.append((f"{pct}%", what, f"{r['kib']} vs {r[best]} {unit} ({NAMES.get(best, best)})"))
    r = rows[LOSS[0]]
    others = {k: num(v) for k, v in r.items() if k != "kib" and num(v) is not None}
    best = min(others, key=others.get)
    loss = f"Not ahead everywhere: install takes {r['kib']} s for kib, {r[best]} s for {NAMES.get(best, best)} (download included)."
    passed, total = conf.group(1), conf.group(2)
    tiles.insert(0, (f"{math.floor(int(passed) / int(total) * 100)}%", "Kubernetes conformance", f"{passed} of {total} tests, v1.37.3"))
    foot = (f"Each figure against the best of k3s, k0s, MicroK8s, kubeadm and kind on that measure, rounded down.|"
            f"kib {version.group(1) if version else ''} and each of them alone on a machine of GitHub's{' (' + machine.group(1) + ')' if machine else ''}, medians of several runs.|"
            f"Every value is in docs/compare-50-pods.md.")
    print("alt text: kib against the best of k3s, k0s, MicroK8s, kubeadm and kind, measure by measure: "
          + "; ".join(f"{big} {what}" for big, what, _ in tiles) + "; " + loss.split(": ", 1)[1])
    if not shutil.which("ffmpeg"):
        sys.exit("stats.py: ffmpeg is needed")
    for theme in ("light", "dark"):
        svg = draw(tiles, loss, foot, theme)
        with tempfile.TemporaryDirectory() as tmp:
            src = os.path.join(tmp, "s.svg")
            open(src, "w").write(svg)
            out = os.path.join(OUT, f"stats-{theme}.png")
            subprocess.run(["ffmpeg", "-hide_banner", "-loglevel", "error", "-y", "-i", src, "-frames:v", "1", out], check=True)
            print(out)


def esc(s):
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def draw(tiles, loss, foot, theme):
    W, COLS, TW, TH, GAP, PAD = 1200, 4, 270, 150, 20, 30
    rows = math.ceil(len(tiles) / COLS)
    H = PAD + 46 + rows * (TH + GAP) + 112
    c = {"light": dict(bg="#ffffff", tile="#f4f6fb", line="#dfe4ee", big="#1f4fd1", text="#1b2433", sub="#5b6475", accent="#14b8a6"),
         "dark": dict(bg="#0d1117", tile="#161b22", line="#30363d", big="#6d9bff", text="#e6edf3", sub="#9aa4b2", accent="#2dd4bf")}[theme]
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" font-family="DejaVu Sans, sans-serif">',
           f'<rect width="{W}" height="{H}" fill="{c["bg"]}"/>',
           f'<text x="{PAD}" y="{PAD + 22}" font-size="24" font-weight="bold" fill="{c["text"]}">kib against the best of five packaged Kubernetes, measure by measure</text>']
    y0 = PAD + 46
    for i, (big, what, detail) in enumerate(tiles):
        x = PAD + (i % COLS) * (TW + GAP)
        y = y0 + (i // COLS) * (TH + GAP)
        first = i == 0
        out.append(f'<rect x="{x}" y="{y}" width="{TW}" height="{TH}" rx="12" fill="{c["tile"]}" stroke="{c["accent"] if first else c["line"]}" stroke-width="{2 if first else 1}"/>')
        out.append(f'<text x="{x + 20}" y="{y + 62}" font-size="46" font-weight="bold" fill="{c["accent"] if first else c["big"]}">{esc(big)}</text>')
        out.append(f'<text x="{x + 20}" y="{y + 96}" font-size="17" font-weight="bold" fill="{c["text"]}">{esc(what)}</text>')
        out.append(f'<text x="{x + 20}" y="{y + 124}" font-size="14" fill="{c["sub"]}">{esc(detail)}</text>')
    y = y0 + rows * (TH + GAP) + 18
    out.append(f'<text x="{PAD}" y="{y}" font-size="15" fill="{c["text"]}">{esc(loss)}</text>')
    for k, part in enumerate(foot.split("|")):
        out.append(f'<text x="{PAD}" y="{y + 26 + 20 * k}" font-size="13" fill="{c["sub"]}">{esc(part)}</text>')
    out.append("</svg>")
    return "\n".join(out)


if __name__ == "__main__":
    main()
