#!/usr/bin/env python3
"""Turns the files from measure.py into docs/results tables: report.py <directory>

Times are in seconds from the moment the fault was requested. Every cell is the
median of the rounds, with the smallest and largest value behind it.
"""
import datetime, glob, json, math, statistics, sys


def seconds(text):
    return datetime.datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()


def percentile(values, p):
    values = sorted(values)
    return values[math.ceil(p * len(values)) - 1] if values else None


def facts(m):
    start, end = m["injected"], m["recovered"]
    rows = sorted((seconds(at), ms, outcome) for at, ms, outcome, _, _ in m["requests"])
    good = [at for at, _, outcome in rows if outcome == "success"]
    bad = [at for at, _, outcome in rows if outcome != "success"]
    restoring = next(seconds(e["at"]) for e in m["run"]["timeline"] if e["type"] == "experiment.restoring")

    def latency(a, b, p):
        return percentile([ms for at, ms, outcome in rows if a <= at < b and outcome == "success"], p)

    def event(kind, after=start, before=end):
        return next((seconds(e["at"]) - start for e in m["run"]["timeline"] if e["type"] == kind and after <= seconds(e["at"]) < before), None)

    old = m["before"]["leader"]
    elected = next((v["at"] - start for v in m["views"] if v["at"] > start and v["quorum"] and v["leader"] and v["leader"] != old), None)
    placed = event("route.added", before=restoring)
    return {
        "requests": len(rows), "failed": len(bad), "failed outside the fault": sum(not start <= at <= end for at in bad),
        "last failure": max((at - start for at in bad if at >= start), default=None),
        "longest gap between successes": max((b - a for a, b in zip(good, good[1:]) if b >= start and a <= end), default=None),
        "route removed": event("route.removed"), "replacement serving": placed,
        "another voter leads": elected, "terms used": m["after"]["term"] - m["before"]["term"],
        "p50 before": latency(0, start, .5), "p50 during": latency(m["applied"], restoring, .5), "p50 after": latency(end, end + 1e6, .5),
        "p99 before": latency(0, start, .99), "p99 during": latency(m["applied"], restoring, .99), "p99 after": latency(end, end + 1e6, .99),
        "requests per second during": sum(m["applied"] <= at < restoring for at in good) / (restoring - m["applied"]),
        "fault to healthy lab": end - start,
        "client and controller agree": m["run"]["summary"]["success"] == len(good) and m["run"]["summary"]["errors"] + m["run"]["summary"]["timeouts"] == len(bad),
    }


def cell(values, digits):
    have = [v for v in values if v is not None]
    if not have:
        return "–"
    text = lambda v: f"{v:.{digits}f}"
    result = text(statistics.median(have))
    if text(min(have)) != text(max(have)):
        result += f" ({text(min(have))}–{text(max(have))})"
    return result + (f", in {len(have)} of {len(values)}" if len(have) < len(values) else "")


folder = sys.argv[1]
order = ["stopWorker", "stopLeader", "isolateVoter", "delayLink", "cpuPressure", "memoryPressure", "trafficSpike"]
data = {a: [facts(json.load(open(f))) for f in sorted(glob.glob(f"{folder}/{a}-*.json"))] for a in order}
data = {a: rows for a, rows in data.items() if rows}
tables = [
    ("What the client saw", [("failed", 0), ("requests", 0), ("last failure", 2), ("longest gap between successes", 2)]),
    ("What the platform did", [("route removed", 1), ("replacement serving", 1), ("another voter leads", 1), ("terms used", 0), ("fault to healthy lab", 1)]),
    ("Latency of successful requests, ms", [("p50 before", 0), ("p50 during", 0), ("p50 after", 0), ("p99 before", 0), ("p99 during", 0), ("p99 after", 0), ("requests per second during", 1)]),
]
for title, columns in tables:
    print(f"### {title}\n\n| Fault | Runs | " + " | ".join(c.capitalize() for c, _ in columns) + " |\n|" + " --- |" * (len(columns) + 2))
    for action, rows in data.items():
        print(f"| {action} | {len(rows)} | " + " | ".join(cell([r[c] for r in rows], d) for c, d in columns) + " |")
    print()
every = [r for rows in data.values() for r in rows]
print(f"Failures outside a fault's time: {sum(r['failed outside the fault'] for r in every)}. "
      f"Runs whose raw client log matches the controller's summary: {sum(r['client and controller agree'] for r in every)} of {len(every)}.")
