#!/usr/bin/env python3
"""docs/compare.gif: the README's animated comparison, one measure at a time, bars that grow
at the same pace for every distribution (so the smallest stops first), kib's in blue.

Every figure is read from the measurements' own pages, never written here:
  - docs/compare.md, its "## Figures" table (kib, k3s, k0s, MicroK8s, kubeadm, kind on
    identical Azure VMs) and its "Versions:" line;
  - docs/benchmarks.md, the table of "## In place of kubelet on a real cluster" (kib nodes
    against kubelet + containerd on a homelab).
The footer of each scene names the page, the kib version and the date (the page's last
commit, or the file's own date when it has changes not committed yet).

Needs only python3 and ffmpeg built with librsvg (Debian's is): the frames are SVG, ffmpeg
rasterizes them and makes the GIF with a palette of its own.
   python3 hack/compare/gif.py                 writes docs/compare.gif
   python3 hack/compare/gif.py --frames DIR    also keeps the PNG frames in DIR, to look at"""
import datetime, os, re, shutil, subprocess, sys, tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
COMPARE = os.path.join(ROOT, "docs", "compare.md")
BENCH = os.path.join(ROOT, "docs", "benchmarks.md")
OUT = os.path.join(ROOT, "docs", "compare.gif")

# The rows of docs/compare.md shown, by their label there, with the title of the scene.
ROWS = [
    ("Start to a Ready node", "Start to a Ready node"),
    ("Memory at rest, fresh: anonymous, of its processes", "Memory at rest, the cluster's own processes"),
    ("CPU at rest, fresh (100% = one vCPU of 4)", "CPU at rest (100% = one vCPU of 4)"),
    ("80 real pods: all Running", "80 real pods, until all Running"),
    ("10,000 pods: all scheduled", "10,000 pods (100 kwok nodes), until all scheduled"),
    ("Density: anonymous memory of its processes, per pod", "Memory per pod, one node filled (max-pods 250)"),
]
W, H, FPS = 800, 420, 10
GROW, HOLD = 18, 27          # frames: the bars growing, then still
BLUE, GREY, INK, MUTED, BG = "#1f6feb", "#8c959f", "#1f2328", "#57606a", "#ffffff"
FONT = "DejaVu Sans, Verdana, sans-serif"


def cells(line):
    return [c.strip() for c in line.strip().strip("|").split("|")]


def table_after(text, heading):
    """The first Markdown table after a heading: its header and its rows, as cells."""
    # The first block of lines after the heading that starts with "|".
    tbl = next(b for b in text[text.index(heading):].split("\n\n") if b.lstrip().startswith("|"))
    rows = [cells(l) for l in tbl.strip().splitlines()]
    return rows[0], rows[2:]


def number(cell):
    """A measured figure as written ("1,052", "0.4", "4 % of a core"), or None ("failed")."""
    m = re.match(r"^\*{0,2}([0-9][0-9,]*(?:\.[0-9]+)?)", cell)
    return (float(m.group(1).replace(",", "")), m.group(1)) if m else None


def dated(path):
    """The date of a page: its last commit, unless it changed since."""
    rel = os.path.relpath(path, ROOT)
    git = lambda *a: subprocess.run(["git", "-C", ROOT, *a], capture_output=True, text=True)
    if git("diff", "--quiet", "HEAD", "--", rel).returncode == 0:
        d = git("log", "-1", "--format=%ad", "--date=short", "--", rel).stdout.strip()
        if d:
            return d
    return datetime.date.fromtimestamp(os.path.getmtime(path)).isoformat()


def compare_scenes():
    text = open(COMPARE).read()
    head, rows = table_after(text, "## Figures")
    dists = head[1:]
    versions = re.search(r"^Versions: (.*)\.$", text, re.M).group(1)
    # "kib 0.5.34 (API server ...)", or the older "kib v1.35.0-kib.0.2.0".
    m = re.search(r"kib ([0-9][0-9.]*) \(", versions) or re.search(r"kib v[0-9.]+-kib\.([0-9.]+)", versions)
    kib = m.group(1)
    vm = re.search(r"Azure VM \(([^:]+): ([^)]*)\)", text)
    foot = (f"docs/compare.md of {dated(COMPARE)}: kib {kib}, each distribution alone on an Azure "
            f"{vm.group(1)} ({vm.group(2).split(', Premium')[0]}). Smaller is better.")
    # "Start to a Ready node (s)": the label, then the unit in the last parentheses.
    by_label = {}
    for r in rows:
        m = re.match(r"^(.*?)(?: \(([^()]*)\))?$", r[0])
        by_label[m.group(1)] = (m.group(2) or "", r[1:])
    scenes = []
    for label, title in ROWS:
        unit, vals = by_label[label]
        bars = [(d, number(v), v) for d, v in zip(dists, vals)]
        scenes.append((title, unit, bars, foot))
    return scenes


def homelab_scene():
    text = open(BENCH).read()
    sec = text[text.index("## In place of kubelet on a real cluster"):]
    head, rows = table_after(sec, "## In place of kubelet on a real cluster")
    date = re.search(r"Measured on (\d{4}-\d{2}-\d{2})", sec).group(1)
    ver = re.search(r"at kib ([0-9.]+)\)", sec).group(1)
    per = next(r for r in rows if r[0] == "Per pod")
    bars = []
    for col, v in zip(head[1:], per[1:]):
        n = number(v)
        bars.append((col.replace("kubelet + containerd", "kubelet+containerd"), n, v))
    foot = (f"docs/benchmarks.md: a homelab (Debian 13, kubeadm 1.35), measured on {date}, recorded at kib {ver}; "
            "RSS of the agent and kib's inits (containerd's shims), by pod. Smaller is better.")
    return ("Memory per pod on a real node, kib in place of kubelet", "MiB", bars, foot)


def esc(s):
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def wrap(s, n):
    words, lines, cur = s.split(), [], ""
    for w in words:
        if len(cur) + len(w) + 1 > n and cur:
            lines.append(cur)
            cur = w
        else:
            cur = f"{cur} {w}".strip()
    return lines + [cur]


def frame(scene, p, index, count):
    """One frame of a scene: p from 0 to 1, how far the bars have grown (of the largest)."""
    title, unit, bars, foot = scene
    top = max(n[0] for _, n, _ in bars if n)
    # Room for the longest name on the left (about 8.6 px a character at 15 px, bold).
    x0, x1 = max(150, 36 + 8.6 * max(len(n) for n, _, _ in bars)), W - 120
    rows = len(bars)
    band = min(44, (H - 150) / rows)
    y0 = 92
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" font-family="{FONT}">',
           f'<rect width="{W}" height="{H}" fill="{BG}"/>',
           f'<text x="24" y="40" font-size="23" font-weight="bold" fill="{INK}">{esc(title)}</text>',
           f'<text x="{W - 24}" y="40" font-size="14" fill="{MUTED}" text-anchor="end">{index}/{count}</text>',
           f'<text x="24" y="66" font-size="14" fill="{MUTED}">{esc(unit and f"in {unit}, " or "")}as measured</text>']
    for i, (name, n, raw) in enumerate(bars):
        y = y0 + i * band
        kib = name.startswith("kib")
        color = BLUE if kib else GREY
        weight = "bold" if kib else "normal"
        out.append(f'<text x="{x0 - 12}" y="{y + band / 2 + 5:.1f}" font-size="15" font-weight="{weight}" '
                   f'fill="{INK}" text-anchor="end">{esc(name)}</text>')
        bh = band * 0.62
        if n is None:
            if p >= 1:
                out.append(f'<text x="{x0}" y="{y + band / 2 + 5:.1f}" font-size="14" fill="{MUTED}">'
                           f'not measured ({esc(raw)}, see the page)</text>')
            continue
        full = n[0] / top * (x1 - x0)
        w = min(full, p * (x1 - x0))
        w = max(w, 3)
        out.append(f'<rect x="{x0}" y="{y + (band - bh) / 2:.1f}" width="{w:.1f}" height="{bh:.1f}" rx="4" fill="{color}"/>')
        if w >= full - 0.01 or p >= 1:
            label = n[1] + (f" {unit}" if unit and unit != "%" else unit)
            out.append(f'<text x="{x0 + w + 8:.1f}" y="{y + band / 2 + 5:.1f}" font-size="15" font-weight="{weight}" '
                       f'fill="{INK}">{esc(label)}</text>')
    for j, l in enumerate(wrap(foot, 100)):
        out.append(f'<text x="24" y="{H - 34 + j * 17}" font-size="12.5" fill="{MUTED}">{esc(l)}</text>')
    out.append("</svg>")
    return "\n".join(out)


def main():
    keep = sys.argv[sys.argv.index("--frames") + 1] if "--frames" in sys.argv else None
    if not shutil.which("ffmpeg"):
        sys.exit("gif.py: ffmpeg is needed")
    scenes = compare_scenes() + [homelab_scene()]
    tmp = tempfile.mkdtemp(prefix="kib-gif.")
    k = 0
    for s, scene in enumerate(scenes):
        for f in range(GROW + HOLD):
            t = min(1.0, (f + 1) / GROW)
            p = 1 - (1 - t) ** 2   # ease out
            k += 1
            open(os.path.join(tmp, f"f{k:04d}.svg"), "w").write(frame(scene, p, s + 1, len(scenes)))
    ff = ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y", "-framerate", str(FPS), "-i", os.path.join(tmp, "f%04d.svg")]
    subprocess.run(ff + [os.path.join(tmp, "f%04d.png")], check=True)
    png = ["ffmpeg", "-hide_banner", "-loglevel", "error", "-y", "-framerate", str(FPS), "-i", os.path.join(tmp, "f%04d.png")]
    subprocess.run(png + ["-vf", "split[a][b];[a]palettegen=max_colors=32:reserve_transparent=0[p];[b][p]paletteuse=dither=none",
                          "-loop", "0", OUT], check=True)
    if keep:
        os.makedirs(keep, exist_ok=True)
        for f in os.listdir(tmp):
            if f.endswith(".png"):
                shutil.copy(os.path.join(tmp, f), keep)
    shutil.rmtree(tmp)
    print(f"{os.path.relpath(OUT, ROOT)}: {len(scenes)} scenes, {k} frames, {os.path.getsize(OUT):,} bytes")


if __name__ == "__main__":
    main()
