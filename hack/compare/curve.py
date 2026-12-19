#!/usr/bin/env python3
"""The curve of hack/compare.sh: seconds until every pod is scheduled, against the number of
pods (10 to 100,000, 1,000 kwok nodes), one line per distribution, both axes logarithmic.
   curve.py DIR OUT_PREFIX DIST...   writes OUT_PREFIX-light.svg and OUT_PREFIX-dark.svg"""
import json, math, os, sys

d, prefix, dists = sys.argv[1], sys.argv[2], sys.argv[3:]
SIZES = [10, 100, 1000, 10000, 100000]
data = {}
for x in dists:
    # A size is a point only when its step is recorded ok (results without the step's status,
    # older ones, count on the result itself) and every pod was scheduled in time.
    steps = {}
    p = os.path.join(d, f"{x}.txt")
    for line in open(p) if os.path.exists(p) else []:
        k, _, v = line.strip().partition(" ")
        steps[k] = v
    if steps.get("aborted") or any(steps.get(s) == "failed" for s in ("install", "start", "api_up", "node_ready")):
        steps = None  # the cluster never came up: no point is a measurement
    pts = {}
    p = os.path.join(d, f"{x}.txt.curve")
    for line in open(p) if os.path.exists(p) and steps is not None else []:
        if not line.startswith("{"):
            continue
        try:
            b = json.loads(line)
        except ValueError:
            continue
        if steps.get(f"curve_{b.get('pods')}", "ok") != "ok":
            continue
        if not b.get("timed_out") and b.get("scheduled") == b.get("pods") and b.get("all_scheduled_seconds", 0) > 0:
            pts[b["pods"]] = b["all_scheduled_seconds"]
    data[x] = [(n, pts[n]) for n in SIZES if n in pts]

# kubeadm with its scheduler allowed 500 requests a second (the tuned run), when measured.
extra = os.path.join(d, "kubeadm-tuned.txt.curve")
if os.path.exists(extra) and "kubeadm" in dists:
    pts = {}
    for line in open(extra):
        try:
            b = json.loads(line)
        except ValueError:
            continue
        if not b.get("timed_out") and b.get("scheduled") == b.get("pods") and b.get("all_scheduled_seconds", 0) > 0:
            pts[b["pods"]] = b["all_scheduled_seconds"]
    if pts:
        dists = dists + ["kubeadm, tuned"]
        data["kubeadm, tuned"] = [(n, pts[n]) for n in SIZES if n in pts]

# The reference categorical palette, slots in fixed order (light, dark).
SLOTS = [("#257de0", "#338ced"), ("#f47230", "#e76624"), ("#00b894", "#00a888"),
         ("#f2a600", "#d28e05"), ("#ee7fac", "#e24d8b"), ("#008a17", "#0aac23"), ("#6a4ce2", "#9887ef")]
MODES = {"light": dict(bg="#ffffff", text="#191919", muted="#666666", grid="#e6e6e6"),
         "dark": dict(bg="#191919", text="#efefef", muted="#9c9c9c", grid="#333333")}

W, H = 760, 420
L, R, T, B = 64, 120, 40, 52  # room on the right for the names at the line ends
ys = [v for pts in data.values() for _, v in pts] or [1]
y0 = 10 ** math.floor(math.log10(min(ys)))
y1 = 10 ** math.ceil(math.log10(max(ys)))
if y1 <= y0:
    y1 = y0 * 10
def X(n): return L + (math.log10(n) - 1) / 4 * (W - L - R)
def Y(v): return T + (1 - (math.log10(v) - math.log10(y0)) / (math.log10(y1) - math.log10(y0))) * (H - T - B)
def fmt_s(v): return f"{v:,.0f} s" if v >= 10 else f"{v:.1f} s" if v >= 1 else f"{v:.2f} s"

for mode, c in MODES.items():
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" '
           f'font-family="-apple-system,Segoe UI,Helvetica,Arial,sans-serif" font-size="12">',
           f'<rect width="{W}" height="{H}" fill="{c["bg"]}"/>',
           f'<text x="{L}" y="22" fill="{c["text"]}" font-size="14" font-weight="600">Seconds until every pod is scheduled (lower is better)</text>']
    e = int(math.log10(y0))
    while 10 ** e <= y1:  # horizontal grid, one line per decade
        v = 10 ** e
        out.append(f'<line x1="{L}" x2="{W - R}" y1="{Y(v):.1f}" y2="{Y(v):.1f}" stroke="{c["grid"]}"/>')
        out.append(f'<text x="{L - 8}" y="{Y(v) + 4:.1f}" fill="{c["muted"]}" text-anchor="end">{fmt_s(v)}</text>')
        e += 1
    for n in SIZES:
        out.append(f'<text x="{X(n):.1f}" y="{H - B + 18}" fill="{c["muted"]}" text-anchor="middle">{n:,}</text>')
    out.append(f'<text x="{(L + W - R) / 2:.1f}" y="{H - 12}" fill="{c["muted"]}" text-anchor="middle">pods, on 1,000 kwok nodes</text>')
    missing = [x for x in dists if not data[x]]
    if missing:  # said on the chart, so that a missing line is not read as a fast one
        out.append(f'<text x="{W - 8}" y="22" fill="{c["muted"]}" text-anchor="end">not measured: {", ".join(missing)}</text>')
    ends = []
    for i, x in enumerate(dists):
        pts = data[x]
        if not pts:
            continue
        col = SLOTS[i % len(SLOTS)][0 if mode == "light" else 1]
        width = 3 if x == "kib" else 2
        path = " ".join(f"{'M' if j == 0 else 'L'}{X(n):.1f},{Y(v):.1f}" for j, (n, v) in enumerate(pts))
        out.append(f'<path d="{path}" fill="none" stroke="{col}" stroke-width="{width}" stroke-linejoin="round" stroke-linecap="round"/>')
        for n, v in pts:
            out.append(f'<circle cx="{X(n):.1f}" cy="{Y(v):.1f}" r="4" fill="{col}" stroke="{c["bg"]}" stroke-width="2">'
                       f'<title>{x}: {n:,} pods scheduled in {fmt_s(v)}</title></circle>')
        n, v = pts[-1]
        ends.append([Y(v), x, X(n), pts[-1]])
    # Names at the line ends, nudged apart so they never collide.
    ends.sort()
    for k in range(1, len(ends)):
        ends[k][0] = max(ends[k][0], ends[k - 1][0] + 14)
    for y, x, xe, (n, v) in ends:
        label = x if n == SIZES[-1] else f"{x} (stops at {n:,})"
        out.append(f'<text x="{xe + 10:.1f}" y="{y + 4:.1f}" fill="{c["text"]}" font-weight="{600 if x == "kib" else 400}">{label}</text>')
    out.append("</svg>")
    open(f"{prefix}-{mode}.svg", "w").write("\n".join(out))
