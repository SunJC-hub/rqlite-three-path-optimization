#!/usr/bin/env python3
"""Combine the two independent c=32 stable-retest batches (read-only on raw summaries).

Inputs:
  ../稳定复测分析/summary.json
  ../稳定复测分析_第二批/summary.json
Outputs (next to this script's parent analysis folder):
  稳定复测分析/两批合并.json
  稳定复测分析/两批合并.md
"""
from __future__ import annotations

import json
import statistics
from pathlib import Path

HERE = Path(__file__).resolve().parent
BASE = HERE.parent
INPUTS = [
    ("第一批", BASE / "稳定复测分析" / "summary.json"),
    ("第二批", BASE / "稳定复测分析_第二批" / "summary.json"),
]
OUT_DIR = BASE / "稳定复测分析"


def median(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def r1(x, n=1):
    return None if x is None else round(x, n)


def load():
    batches = []
    for name, path in INPUTS:
        data = json.loads(path.read_text(encoding="utf-8"))
        for rec in data["records"]:
            rec = dict(rec)
            rec["batch"] = name
            rec["uid"] = f"{name}-r{rec['rep']}"
            batches.append(rec)
    return batches


def summarize(records, label):
    out = {"label": label, "groups": {}}
    for scenario in ("healthy", "sigstop"):
        sub = [r for r in records if r["concurrency"] == 32 and r["scenario"] == scenario]
        if not sub:
            continue
        by_variant = {}
        for variant in ("native", "proxy", "inproc"):
            rows = [r for r in sub if r["variant"] == variant]
            if not rows:
                continue
            by_variant[variant] = {
                "n": len(rows),
                "qps_median": r1(median([r["qps"] for r in rows])),
                "qps_min": r1(min(r["qps"] for r in rows)),
                "qps_max": r1(max(r["qps"] for r in rows)),
                "p50_ms_median": r1(median([r["p50_ms"] for r in rows]), 3),
                "p99_ms_median": r1(median([r["p99_ms"] for r in rows]), 3),
                "p999_ms_median": r1(median([r["p999_ms"] for r in rows]), 3),
                "max_ms_median": r1(median([r["max_ms"] for r in rows]), 3),
                "max_ms_max": r1(max(r["max_ms"] for r in rows), 3),
                "final_errors_total": sum(r["final_errors"] for r in rows),
                "client_cpu_pct_median": r1(median([r["client_cpu_pct"] for r in rows])),
                "router_cpu_pct_median": r1(median([r["router_cpu_pct"] for r in rows])),
                "combined_client_side_cpu_pct_median": r1(median([r["combined_client_side_cpu_pct"] for r in rows])),
                "client_side_cpu_us_per_read_median": r1(median([r["client_side_cpu_us_per_read"] for r in rows])),
                "timeout_runs": sum((r["replica_timeouts"] or 0) > 0 for r in rows),
                "timeouts_total": sum((r["replica_timeouts"] or 0) for r in rows),
                "successful_fallbacks_total": sum((r["successful_fallbacks"] or 0) for r in rows),
                "semantic_errors_total": sum((r["replica_semantic_errors"] or 0) for r in rows),
                "router_client_errors_total": sum((r["router_client_errors"] or 0) for r in rows),
            }
        ratios = {}
        for other in ("native", "proxy"):
            vals = []
            for uid in sorted({r["uid"] for r in sub if r["variant"] == "inproc"}):
                a = next(r for r in sub if r["uid"] == uid and r["variant"] == "inproc")
                b = next(r for r in sub if r["uid"] == uid and r["variant"] == other)
                vals.append(100 * a["qps"] / b["qps"])
            ratios[f"inproc_vs_{other}_pct"] = [r1(v) for v in vals]
            ratios[f"inproc_vs_{other}_pct_median"] = r1(median(vals))
            ratios[f"inproc_vs_{other}_pct_min"] = r1(min(vals))
            ratios[f"inproc_vs_{other}_pct_max"] = r1(max(vals))
        out["groups"][scenario] = {"variants": by_variant, "paired_ratios": ratios}
    return out


def main():
    records = load()
    result = {"batches": {}}
    for name, _ in INPUTS:
        result["batches"][name] = summarize([r for r in records if r["batch"] == name], name)
    result["batches"]["合并10轮"] = summarize(records, "合并10轮")
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUT_DIR / "两批合并.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    lines = ["# P1-1 c=32 两批稳定复测合并汇总", "", "> 由 `combine_retest.py` 从两份 `summary.json` 计算；两批均为独立的 5 轮，参数相同（tmpfs 五节点，20 s + 2 s 预热，写干扰 b=8 c=1，每轮新集群）。保留所有轮次，包括第一批第 5 轮的宿主波动。", ""]
    for name in ("第一批", "第二批", "合并10轮"):
        b = result["batches"][name]
        lines += [f"## {name}", "", "| 场景 | 入口 | n | QPS中位 [最小,最大] | p50 ms | p99 ms | p99.9 ms | 最大延迟中位 ms | 最终错误合计 | 客户端CPU% | 路由器CPU% | 客户端侧合计CPU% | CPU µs/读 |", "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
        for scenario in ("healthy", "sigstop"):
            if scenario not in b["groups"]:
                continue
            g = b["groups"][scenario]
            for variant, label in (("native", "native-rr"), ("proxy", "优化代理"), ("inproc", "进程内")):
                if variant not in g["variants"]:
                    continue
                v = g["variants"][variant]
                lines.append(f"| {scenario} | {label} | {v['n']} | {v['qps_median']:.0f} [{v['qps_min']:.0f},{v['qps_max']:.0f}] | {v['p50_ms_median']:.3f} | {v['p99_ms_median']:.3f} | {v['p999_ms_median']:.3f} | {v['max_ms_median']:.3f} | {v['final_errors_total']} | {v['client_cpu_pct_median']:.1f} | {v['router_cpu_pct_median'] if v['router_cpu_pct_median'] is not None else 'NA'} | {v['combined_client_side_cpu_pct_median']:.1f} | {v['client_side_cpu_us_per_read_median']:.1f} |")
        lines += [""]
        for scenario in ("healthy", "sigstop"):
            if scenario not in b["groups"]:
                continue
            r = b["groups"][scenario]["paired_ratios"]
            lines.append(f"- {scenario} 同轮配对：进程内/native 中位 {r['inproc_vs_native_pct_median']:.1f}%（{r['inproc_vs_native_pct_min']:.1f}%–{r['inproc_vs_native_pct_max']:.1f}%）：{r['inproc_vs_native_pct']}；进程内/代理 中位 {r['inproc_vs_proxy_pct_median']:.1f}%（{r['inproc_vs_proxy_pct_min']:.1f}%–{r['inproc_vs_proxy_pct_max']:.1f}%）：{r['inproc_vs_proxy_pct']}")
        lines.append("")
    (OUT_DIR / "两批合并.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"wrote {OUT_DIR / '两批合并.json'} and {OUT_DIR / '两批合并.md'}")


if __name__ == "__main__":
    main()
