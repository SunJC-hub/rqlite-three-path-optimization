#!/usr/bin/env python3
"""Analyse the W3-A adaptive batching experiment."""
import csv
import glob
import json
import os
import statistics

RES = "/root/rqlite-course/results/w3/A-adaptive"
TARGET = 50000

rows = []
for d in sorted(glob.glob(os.path.join(RES, "static-b*"))):
    summary = json.load(open(os.path.join(d, "summary.json")))
    lat = []
    with open(os.path.join(d, "lat.csv")) as fh:
        for row in csv.DictReader(fh):
            lat.append(int(row["latency_us"]))
    viol = sum(1 for x in lat if x > TARGET)
    rows.append(
        dict(
            config=os.path.basename(d),
            stmt_s=summary["statements_per_sec"],
            p50=statistics.median(lat),
            p99=sorted(lat)[int(len(lat) * 0.99)],
            max=max(lat),
            viol=viol / len(lat) * 100,
            final_batch="-",
        )
    )

apath = os.path.join(RES, "adaptive", "summary.json")
a = json.load(open(apath))
rows.append(
    dict(
        config="adaptive",
        stmt_s=a["statements_per_sec"],
        p50=a["p50_us"],
        p99=a["p99_us"],
        max=a["max_us"],
        viol=a["slo_violations"] / max(a["requests"], 1) * 100,
        final_batch=a["final_batch"],
    )
)

print("config\tstmt_s\tp50_us\tp99_us\tmax_us\tviol_rate(>50ms)\tfinal_batch")
for r in rows:
    print(
        f"{r['config']}\t{r['stmt_s']:.1f}\t{r['p50']:.0f}\t{r['p99']:.0f}\t"
        f"{r['max']:.0f}\t{r['viol']:.2f}%\t{r['final_batch']}"
    )

print("\nadaptive batch timeline (sampled):")
timeline = a.get("timeline", [])
step = max(1, len(timeline) // 12)
for p in timeline[::step]:
    print(
        "  t={:>5}ms batch={:>3} p99={:>7.0f}us avg={:>6.0f}us".format(
            p["t_ms"], p["batch"], p["p99_us"], p["avg_us"]
        )
    )
