#!/usr/bin/env python3
"""Read-only analysis of the P1-1 in-process RoundTripper pilot artifacts.

Writes summary.json and tables.md next to this script by default. No delivered
formal result is read or modified.
"""
from __future__ import annotations

import argparse
import json
import statistics
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
DEFAULT_RESULTS = (
    ROOT
    / "分布式数据库大作业优化版"
    / "组员材料包-20261206-v2"
    / "后续优化版本"
    / "B_读取路径"
    / "优化版本"
    / "结果"
    / "进程内路由原型"
)


def read_json(path: Path):
    return json.loads(path.read_text(encoding="utf-8"))


def avg_cpu(path: Path):
    if not path.exists():
        return None
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        if line.strip().startswith("Average:"):
            try:
                return float(line.split()[7])
            except (IndexError, ValueError):
                return None
    return None


def median(values):
    values = [v for v in values if v is not None]
    return statistics.median(values) if values else None


def rnd(value, digits=1):
    return None if value is None else round(value, digits)


def fmt(value, digits=1, suffix=""):
    return "NA" if value is None else f"{value:.{digits}f}{suffix}"


def collect(results: Path):
    records = []
    for concurrency in (8, 32):
        for scenario in ("healthy", "sigstop"):
            for rep in range(1, 6):
                for variant in ("native", "proxy", "inproc"):
                    directory = results / f"c{concurrency}" / scenario / f"{variant}-r{rep}"
                    if not (directory / "read.json").exists():
                        continue
                    summary = read_json(directory / "read.json")
                    latency = summary["latency"]
                    client_cpu = avg_cpu(directory / "pidstat-client.txt")
                    router_cpu = avg_cpu(directory / "pidstat-router.txt") if variant == "proxy" else 0.0
                    routing = read_json(directory / "router-stats.json") if (directory / "router-stats.json").exists() else {}
                    combined = None
                    if client_cpu is not None:
                        combined = client_cpu + (router_cpu or 0.0)
                    qps = summary["requests_per_sec"]
                    records.append(
                        {
                            "concurrency": concurrency,
                            "scenario": scenario,
                            "rep": rep,
                            "variant": variant,
                            "requests": summary["requests"],
                            "final_errors": summary["errors"],
                            "qps": qps,
                            "p50_ms": latency["p50_us"] / 1000,
                            "p99_ms": latency["p99_us"] / 1000,
                            "p999_ms": latency["p999_us"] / 1000,
                            "max_ms": latency["max_us"] / 1000,
                            "client_cpu_pct": client_cpu,
                            "router_cpu_pct": router_cpu if variant == "proxy" else None,
                            "combined_client_side_cpu_pct": combined,
                            "client_side_cpu_us_per_read": (
                                combined * 10000 / qps if combined is not None and qps > 0 else None
                            ),
                            "router_errors": routing.get("errors"),
                            "router_client_errors": routing.get("client_errors"),
                            "replica_hits": routing.get("replica_hits"),
                            "leader_hits": routing.get("leader_hits"),
                            "fallbacks": routing.get("fallbacks"),
                            "successful_fallbacks": routing.get("successful_fallbacks"),
                            "replica_timeouts": routing.get("replica_timeouts"),
                            "replica_semantic_errors": routing.get("replica_semantic_errors"),
                            "replicas": routing.get("replicas"),
                        }
                    )
    return records


def summarize(records):
    groups = {}
    for conc in (8, 32):
        for scenario in ("healthy", "sigstop"):
            subset = [r for r in records if r["concurrency"] == conc and r["scenario"] == scenario]
            if not subset:
                continue
            by_variant = {}
            for variant in ("native", "proxy", "inproc"):
                rows = [r for r in subset if r["variant"] == variant]
                if not rows:
                    continue
                by_variant[variant] = {
                    "n": len(rows),
                    "qps_median": rnd(median([r["qps"] for r in rows])),
                    "qps_min": rnd(min(r["qps"] for r in rows)),
                    "qps_max": rnd(max(r["qps"] for r in rows)),
                    "p50_ms_median": rnd(median([r["p50_ms"] for r in rows]), 3),
                    "p99_ms_median": rnd(median([r["p99_ms"] for r in rows]), 3),
                    "p999_ms_median": rnd(median([r["p999_ms"] for r in rows]), 3),
                    "max_ms_median": rnd(median([r["max_ms"] for r in rows]), 3),
                    "final_errors_total": sum(r["final_errors"] for r in rows),
                    "client_cpu_pct_median": rnd(median([r["client_cpu_pct"] for r in rows])),
                    "router_cpu_pct_median": rnd(median([r["router_cpu_pct"] for r in rows])),
                    "combined_client_side_cpu_pct_median": rnd(
                        median([r["combined_client_side_cpu_pct"] for r in rows])
                    ),
                    "client_side_cpu_us_per_read_median": rnd(
                        median([r["client_side_cpu_us_per_read"] for r in rows])
                    ),
                    "timeout_runs": sum((r["replica_timeouts"] or 0) > 0 for r in rows),
                    "timeouts_total": sum((r["replica_timeouts"] or 0) for r in rows),
                    "successful_fallbacks_total": sum((r["successful_fallbacks"] or 0) for r in rows),
                    "semantic_errors_total": sum((r["replica_semantic_errors"] or 0) for r in rows),
                }
            ratios = {}
            for other in ("native", "proxy"):
                if other not in by_variant or "inproc" not in by_variant:
                    continue
                per_rep = []
                for rep in sorted({r["rep"] for r in subset if r["variant"] == "inproc"}):
                    aa = [r for r in subset if r["rep"] == rep and r["variant"] == "inproc"]
                    bb = [r for r in subset if r["rep"] == rep and r["variant"] == other]
                    if not aa or not bb:
                        continue
                    a, b = aa[0], bb[0]
                    per_rep.append(100 * a["qps"] / b["qps"])
                if per_rep:
                    ratios[f"inproc_vs_{other}_pct_per_rep"] = [rnd(v) for v in per_rep]
                    ratios[f"inproc_vs_{other}_pct_median_of_ratios"] = rnd(median(per_rep))
            groups[f"c{conc}_{scenario}"] = {"variants": by_variant, "paired_ratios": ratios}
    return groups


def make_tables(records, summary, results=DEFAULT_RESULTS):
    out = ["# P1-1 进程内 RoundTripper 开发性对照自动汇总", ""]
    out += [
        "> 由 `analyze_p1.py` 从原始 JSON 生成。数据属于开发性重复，不是正式交付数据。",
        "> 解释前先检查各入口范围与执行顺序；首批 c=32 五轮曾出现严重宿主漂移，新复测是否消除漂移必须看原始轮次，不能只凭本表自动判定。",
        "",
        "## 组级汇总（每格为 5 轮中位数，另列错误合计与 CPU）",
        "",
        "| 场景 | 入口 | QPS中位 [最小,最大] | p50 ms | p99 ms | p99.9 ms | 最大 ms | 最终错误 | 客户端CPU% | 路由器CPU% | 客户端侧合计CPU% | CPU µs/读 |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    labels = {"native": "native-rr", "proxy": "优化代理", "inproc": "进程内"}
    for conc in (8, 32):
        for scenario in ("healthy", "sigstop"):
            key = f"c{conc}_{scenario}"
            if key not in summary:
                continue
            for variant in ("native", "proxy", "inproc"):
                if variant not in summary[key]["variants"]:
                    continue
                v = summary[key]["variants"][variant]
                out.append(
                    f"| c={conc} {scenario} | {labels[variant]} | {v['qps_median']:.0f} [{v['qps_min']:.0f},{v['qps_max']:.0f}] | "
                    f"{v['p50_ms_median']:.3f} | {v['p99_ms_median']:.3f} | {v['p999_ms_median']:.3f} | {v['max_ms_median']:.3f} | "
                    f"{v['final_errors_total']} | {fmt(v['client_cpu_pct_median'],1)} | {fmt(v['router_cpu_pct_median'],1)} | "
                    f"{fmt(v['combined_client_side_cpu_pct_median'],1)} | {fmt(v['client_side_cpu_us_per_read_median'],1)} |"
                )
    out += ["", "## 同轮配对比值", "", "| 场景 | 进程内/native | 进程内/代理 |", "|---|---:|---:|"]
    for conc in (8, 32):
        for scenario in ("healthy", "sigstop"):
            key = f"c{conc}_{scenario}"
            if key not in summary:
                continue
            ratios = summary[key]["paired_ratios"]
            native_ratio = ratios.get("inproc_vs_native_pct_median_of_ratios")
            proxy_ratio = ratios.get("inproc_vs_proxy_pct_median_of_ratios")
            nfmt = lambda v: "NA" if v is None else f"{v:.1f}%"
            out.append(f"| c={conc} {scenario} | {nfmt(native_ratio)} | {nfmt(proxy_ratio)} |")
    out += ["", "同轮 QPS 比值（按 rep 1–5，保留全部点，不剔除噪声异常）：", ""]
    for conc in (8, 32):
        for scenario in ("healthy", "sigstop"):
            key = f"c{conc}_{scenario}"
            if key not in summary:
                continue
            r = summary[key]["paired_ratios"]
            if "inproc_vs_native_pct_per_rep" in r:
                out.append(f"- c={conc} {scenario}: 对 native {r['inproc_vs_native_pct_per_rep']}；对代理 {r['inproc_vs_proxy_pct_per_rep']}")
    out += ["", "## 每轮原始指标", "", "| c | 场景 | rep | 入口 | QPS | p99 ms | 最大 ms | 最终错误 | 客户端CPU% | 路由器CPU% |", "|---:|---|---:|---|---:|---:|---:|---:|---:|---:|"]
    for r in records:
        out.append(
            f"| {r['concurrency']} | {r['scenario']} | {r['rep']} | {r['variant']} | {r['qps']:.0f} | {r['p99_ms']:.3f} | {r['max_ms']:.3f} | "
            f"{r['final_errors']} | {fmt(r['client_cpu_pct'],1)} | {fmt(r['router_cpu_pct'],1)} |"
        )
    out += ["", "## SIGSTOP 路径计数（进程内入口）", "", "| c | rep | 读请求(含预热) | 副本超时 | 成功回退 | 路由错误 | 客户端错误 | 最大 ms | 本节点4命中 | 节点5命中 |", "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for conc in (8, 32):
        for rep in range(1, 6):
            matches = [x for x in records if x["concurrency"] == conc and x["scenario"] == "sigstop" and x["rep"] == rep and x["variant"] == "inproc"]
            if not matches:
                continue
            r = matches[0]
            hits = [x.get("hits", 0) for x in (r["replicas"] or [])]
            out.append(
                f"| {conc} | {rep} | {r['replica_hits'] + r['leader_hits']} | {r['replica_timeouts']} | {r['successful_fallbacks']} | "
                f"{r['router_errors']} | {r['router_client_errors']} | {r['max_ms']:.3f} | {hits[0]} | {hits[1]} |"
            )
    out += ["", "## 真实 Raft 分区（进程内入口，单轮 smoke）", ""]
    part_dir = results / "partition"
    if (part_dir / "read.json").exists():
        p = read_json(part_dir / "read.json")
        routing = p["routing"]
        out += [
            f"- 请求 {p['requests']}，QPS {p['requests_per_sec']:.1f}，最终错误 {p['errors']}；最大延迟 {p['latency']['max_us']/1000:.3f} ms。",
            f"- 语义失败 {routing['replica_semantic_errors']}，成功回退 {routing['successful_fallbacks']}，最终客户端错误 {routing['client_errors']}，状态错误 {routing['replica_status_errors']}，超时 {routing['replica_timeouts']}。",
        ]
    return "\n".join(out) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, default=DEFAULT_RESULTS, help="directory containing c8/c32/partition raw results")
    parser.add_argument("--out", type=Path, default=HERE, help="directory for summary.json and tables.md")
    args = parser.parse_args()
    records = collect(args.results)
    summary = summarize(records)
    args.out.mkdir(parents=True, exist_ok=True)
    (args.out / "summary.json").write_text(json.dumps({"groups": summary, "records": records}, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    (args.out / "tables.md").write_text(make_tables(records, summary, args.results), encoding="utf-8")
    print(f"wrote {args.out / 'summary.json'} and {args.out / 'tables.md'} ({len(records)} runs)")


if __name__ == "__main__":
    main()
