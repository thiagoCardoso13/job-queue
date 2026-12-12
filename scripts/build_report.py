"""Builds docs/index.html from the recorded results. Standard library only."""
import html
import json
import re

run = json.load(open("docs/final_run.json"))
bench = json.load(open("docs/bench/results.json"))
pattern = re.compile(r"(\d\d):(\d\d):(\d\d) open jobs: (\d+), kills (\d+), freezes (\d+), db restarts (\d+)")
points = []
for line in open("docs/final_run.log"):
    m = pattern.search(line)
    if m:
        h, mi, s, open_, kills, freezes, db = map(int, m.groups())
        points.append((h * 3600 + mi * 60 + s, open_, kills, freezes, db))
t0 = points[0][0]
points = [(p[0] - t0, *p[1:]) for p in points]

W, H, L, R, T, B = 720, 300, 56, 16, 16, 36
xmax, ymax = points[-1][0], 45000
x = lambda s: L + s / xmax * (W - L - R)
y = lambda v: T + (1 - v / ymax) * (H - T - B)
svg = [f'<svg viewBox="0 0 {W} {H}" role="img" aria-label="Unfinished jobs over time">']
for v in range(0, ymax + 1, 15000):
    svg.append(f'<line class="grid" x1="{L}" x2="{W - R}" y1="{y(v):.1f}" y2="{y(v):.1f}"/>'
               f'<text x="{L - 8}" y="{y(v) + 4:.1f}" text-anchor="end">{v // 1000}k</text>')
for s in range(0, xmax + 1, 30):
    svg.append(f'<text x="{x(s):.1f}" y="{H - 12}" text-anchor="middle">{s} s</text>')
for a, b in zip(points, points[1:]):
    if b[4] > a[4]:
        svg.append(f'<line class="mark" x1="{x(b[0]):.1f}" x2="{x(b[0]):.1f}" y1="{T}" y2="{H - B}"/>'
                   f'<text x="{x(b[0]) + 4:.1f}" y="{T + 10}">db killed</text>')
line = " ".join(f"{x(p[0]):.1f},{y(p[1]):.1f}" for p in points)
svg.append(f'<polyline class="series" points="{line}"/>')
for p in points:
    svg.append(f'<circle class="hit" cx="{x(p[0]):.1f}" cy="{y(p[1]):.1f}" r="7">'
               f'<title>{p[0]} s: {p[1]:,} unfinished, {p[2]} kills, {p[3]} freezes, {p[4]} database kills</title></circle>')
svg.append("</svg>")


def table(head, rows):
    return ("<div class='scroll'><table><tr>" + "".join(f"<th>{html.escape(h)}</th>" for h in head) + "</tr>"
            + "".join("<tr>" + "".join(f"<td>{html.escape(str(c))}</td>" for c in r) + "</tr>" for r in rows)
            + "</table></div>")


checks = [
    ("Accepted jobs missing", run["accepted_but_missing"]),
    ("Jobs left unfinished", run["unfinished"]),
    ("Succeeded ledger jobs without exactly one effect", run["ledger_succeeded_without_exactly_one_effect"]),
    ("Effects from ledger jobs that did not succeed", run["ledger_effects_without_success"]),
    ("Healthy jobs dead, or poison jobs not dead", run["healthy_jobs_dead_or_poison_alive"]),
    ("Succeeded naive jobs without an effect", run["naive_succeeded_without_effect"]),
]
faults = [
    ("Workers killed with SIGKILL", run["kills"]),
    ("Workers frozen past their lease", run["freezes"]),
    ("PostgreSQL killed and restarted", run["db_restarts"]),
    ("Workers taken down by poison jobs", run["poison_exits"]),
    ("Stale results rejected", run["stale_results_rejected"]),
    ("Non-flaky jobs that needed more than one attempt", run["jobs_run_more_than_once"]),
]
page = f"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>job-queue: fault-injection report</title><style>
:root{{--bg:#fcfcfb;--ink:#0b0b0b;--muted:#52514e;--line:#e4e3df;--series:#2a78d6}}
@media(prefers-color-scheme:dark){{:root{{--bg:#1a1a19;--ink:#fff;--muted:#c3c2b7;--line:#383835;--series:#3987e5}}}}
body{{background:var(--bg);color:var(--ink);font:16px/1.55 system-ui,sans-serif;max-width:760px;margin:0 auto;padding:24px}}
.muted,figcaption{{color:var(--muted)}} a{{color:var(--series)}}
table{{border-collapse:collapse;width:100%}} td,th{{border-bottom:1px solid var(--line);padding:6px 8px;text-align:left}}
td+td,th+th{{text-align:right}} .scroll{{overflow-x:auto}} figure{{margin:0}} svg{{width:100%;height:auto}}
svg text{{fill:var(--muted);font-size:11px}} .grid{{stroke:var(--line)}} .mark{{stroke:var(--muted);stroke-dasharray:3 3}}
.series{{fill:none;stroke:var(--series);stroke-width:2}} .hit{{fill:transparent}} .hit:hover{{fill:var(--series)}}
</style></head><body>
<h1>A job queue on PostgreSQL, tested by killing it</h1>
<p>{run["accepted"]:,} jobs, 6 worker processes, and faults injected the whole time. The
<a href="https://github.com/thiagoCardoso13/job-queue/blob/main/docs/PROTOCOL.md">protocol</a> was committed before the
final run, and the run happened once. Verdict: <strong>{run["verdict"]}</strong> ({run["seconds"]:.0f} s, seed {run["seed"]}).</p>
<h2>What had to hold</h2>{table(["Violation", "Found"], checks)}
<h2>What was done to it</h2>{table(["Fault or effect", "Count"], faults)}
<h2>Unfinished jobs while draining</h2>
<figure>{"".join(svg)}<figcaption>From the end of enqueueing to the last reading before the queue emptied. Hover a point for the counts.</figcaption></figure>
<details><summary>Data as a table</summary>{table(["Seconds", "Unfinished", "Kills", "Freezes", "Database kills"], points)}</details>
<h2>What is not exactly once</h2>
<p><strong>{run["naive_jobs_duplicated"]}</strong> jobs that wrote their effect outside the completion transaction did it
more than once ({run["naive_extra_effects"]} extra effects). That is at-least-once delivery, the same thing that happens
with an e-mail or a payment call: the handler has to be idempotent.</p>
<h2>Can the checker fail?</h2>
<p>Yes. With the ownership check removed on purpose, the same test found 32 jobs with a duplicated effect.
<a href="https://github.com/thiagoCardoso13/job-queue/blob/main/docs/MUTATIONS.md">Details</a>.</p>
<h2>Speed</h2>
<p class="muted">Empty jobs, {html.escape(bench["machine"])}. Median of 5 runs.</p>
{table(["Workers", "Concurrency each", "Jobs per second"], [(t["workers"], t["concurrency"], f"{t['jobs_per_second']:,.0f}") for t in bench["throughput"]])}
{table(["Wake-up on an idle worker", "p50", "p99"], [(l["mode"], f"{l['p50_ms']:.1f} ms", f"{l['p99_ms']:.1f} ms") for l in bench["latency"]])}
<h2>Limits</h2>
<p>One machine: no network partitions, disk loss or PostgreSQL failover. A worker frozen inside its completion
transaction holds the row lock until it resumes. The final run used Go 1.27.4; the code was then moved to 1.27.5
for two standard library security fixes.</p>
<p><a href="https://github.com/thiagoCardoso13/job-queue">Source code</a></p></body></html>"""
open("docs/index.html", "w").write(page)
print(len(points), "points")
