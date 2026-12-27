#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""W4-A 补充统计：意图窗口吞吐、重复配对对比、Mann–Whitney 精确置换检验。

背景：rqadapt / rqload 的 `duration_sec` = 实际耗时 − 预热（若长尾请求在 30s 停止信号后
才返回，会拉长分母，低估吞吐）。因此本脚本同时给出两种口径：
  1) 实际完成口径（reported）  = statements / duration_sec（工具原始口径，长尾惩罚）
  2) 意图窗口口径（nominal）   = statements / (duration − warmup)，W4-A 固定 30s−2s=28s
并给出每个 repetition 内与 static-b8 的配对比值，以抵消运行间环境漂移。

用法：
  python scripts/w4_a_extra.py --results results/W4/A --outdir results/W4/A/analysis
输出：
  <outdir>/extra-a.md、<outdir>/extra-a.json
"""
from __future__ import annotations

import argparse
import csv
import glob
import itertools
import json
import os
import statistics
import sys

import numpy as np

CFGS = ["static-b8", "static-b32", "static-b64", "tx-b64", "queued-b1", "adaptive"]
CONTROL = "static-b8"
BOOTSTRAP = 10000
SEED = 42


def parse_duration(s: str) -> float:
    s = str(s or "").strip()
    if not s:
        return 0.0
    if s.endswith("ms"):
        return float(s[:-2]) / 1000.0
    if s.endswith("s"):
        return float(s[:-1])
    if s.endswith("m"):
        return float(s[:-1]) * 60.0
    try:
        return float(s)
    except ValueError:
        return 0.0


def load_json(path: str):
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except Exception:
        return None


def read_latencies(path: str):
    lats = []
    try:
        with open(path, "r", encoding="utf-8", newline="") as fh:
            for row in csv.DictReader(fh):
                try:
                    lats.append(int(row["latency_us"]))
                except Exception:
                    continue
    except Exception:
        return []
    return lats


def pct(sorted_vals, q):
    if not sorted_vals:
        return 0.0
    idx = int(round((len(sorted_vals) - 1) * q))
    return float(sorted_vals[max(0, min(idx, len(sorted_vals) - 1))])


def bootstrap_ci(values, n=BOOTSTRAP, seed=SEED):
    arr = np.asarray(values, dtype=float)
    if arr.size == 0:
        return None, None
    if arr.size == 1:
        return float(arr[0]), float(arr[0])
    rng = np.random.default_rng(seed)
    idx = rng.integers(0, arr.size, size=(n, arr.size))
    meds = np.median(arr[idx], axis=1)
    return float(np.percentile(meds, 2.5)), float(np.percentile(meds, 97.5))


def mwu_exact(x, y):
    """双侧 Mann–Whitney U 精确置换 p（无 ties 假设，小样本可枚举）。"""
    x = [float(v) for v in x]
    y = [float(v) for v in y]
    n1, n2 = len(x), len(y)
    if n1 == 0 or n2 == 0:
        return None, None, None
    combined = sorted([(v, 0) for v in x] + [(v, 1) for v in y], key=lambda t: t[0])
    ranks = {}
    i = 0
    while i < len(combined):
        j = i
        while j + 1 < len(combined) and combined[j + 1][0] == combined[i][0]:
            j += 1
        avg = (i + j) / 2.0 + 1.0
        for k in range(i, j + 1):
            ranks[k] = avg
        i = j + 1
    r1 = sum(ranks[k] for k in range(len(combined)) if combined[k][1] == 0)
    u_obs = r1 - n1 * (n1 + 1) / 2.0
    total = n1 + n2
    u_values = []
    for comb in itertools.combinations(range(total), n1):
        u = sum((k + 1) for k in comb) - n1 * (n1 + 1) / 2.0
        u_values.append(u)
    u_values = np.asarray(u_values, dtype=float)
    p_le = float(np.mean(u_values <= u_obs + 1e-9))
    p_ge = float(np.mean(u_values >= u_obs - 1e-9))
    p = min(1.0, 2.0 * min(p_le, p_ge))
    return float(u_obs), p, total


def main() -> int:
    ap = argparse.ArgumentParser(description="W4-A 补充统计（意图窗口吞吐 + 配对对比 + 精确 MWU）")
    ap.add_argument("--results", default="results/W4/A")
    ap.add_argument("--outdir", default=None)
    args = ap.parse_args()
    root = os.path.abspath(args.results)
    outdir = args.outdir or os.path.join(root, "analysis")
    os.makedirs(outdir, exist_ok=True)

    runs = {}
    for cfg in CFGS:
        dirs = sorted(glob.glob(os.path.join(root, f"{cfg}-r*")))
        vals = []
        for d in dirs:
            if not os.path.isdir(d):
                continue
            s = load_json(os.path.join(d, "summary.json"))
            if not isinstance(s, dict):
                continue
            env = load_json(os.path.join(d, "env.json")) or {}
            dur_nom = parse_duration(env.get("duration", ""))
            warm_nom = parse_duration(env.get("warmup", ""))
            statements = int(s.get("statements") or 0)
            requests = int(s.get("requests") or 0)
            errors = int(s.get("errors") or 0)
            duration_sec = float(s.get("duration_sec") or 0.0)
            window = dur_nom - warm_nom
            lats = read_latencies(os.path.join(d, "lat.csv"))
            if lats:
                lats.sort()
                p50 = pct(lats, 0.50)
                p99 = pct(lats, 0.99)
            else:
                p50 = float(s.get("p50_us") or 0.0)
                p99 = float(s.get("p99_us") or 0.0)
            reported = statements / duration_sec if duration_sec > 0 else 0.0
            nominal = statements / window if window > 0 else reported
            rep = int(os.path.basename(d).rsplit("-r", 1)[1])
            vals.append(dict(
                rep=rep, dir=os.path.basename(d), statements=statements, requests=requests,
                errors=errors, duration_sec=duration_sec, window=window,
                reported_stmt_s=reported, nominal_stmt_s=nominal, p50_us=p50, p99_us=p99,
                wal_growth_mb=int(env.get("wal_growth_mb") or 0),
                cpu_pct=(float(env["leader_cpu_pct"]) if env.get("leader_cpu_pct") is not None else None),
                final_batch=s.get("final_batch"),
                slo_violations=s.get("slo_violations"),
            ))
        runs[cfg] = sorted(vals, key=lambda r: r["rep"])

    groups = {}
    for cfg in CFGS:
        vals = runs.get(cfg) or []
        if not vals:
            continue
        nom = [r["nominal_stmt_s"] for r in vals]
        rep = [r["reported_stmt_s"] for r in vals]
        groups[cfg] = dict(
            n=len(vals),
            nominal_median=statistics.median(nom),
            nominal_ci=bootstrap_ci(nom),
            reported_median=statistics.median(rep),
            p50_median=statistics.median([r["p50_us"] for r in vals]),
            p99_median=statistics.median([r["p99_us"] for r in vals]),
            errors=sum(r["errors"] for r in vals),
            wal_median=statistics.median([r["wal_growth_mb"] for r in vals]),
            cpu_median=statistics.median([r["cpu_pct"] for r in vals if r["cpu_pct"] is not None]) if any(r["cpu_pct"] is not None for r in vals) else None,
            runs=vals,
        )

    # 配对比值（同一 repetition 内）
    paired = {}
    base = {r["rep"]: r for r in runs.get(CONTROL) or []}
    for cfg in CFGS:
        if cfg == CONTROL:
            continue
        ratios = []
        for r in runs.get(cfg) or []:
            b = base.get(r["rep"])
            if b and b["nominal_stmt_s"] > 0:
                ratios.append(r["nominal_stmt_s"] / b["nominal_stmt_s"])
        if ratios:
            paired[cfg] = dict(
                ratios=ratios,
                median=statistics.median(ratios),
                min=min(ratios), max=max(ratios),
                by_rep={r["rep"]: round(r["nominal_stmt_s"] / base[r["rep"]]["nominal_stmt_s"], 2)
                        for r in runs.get(cfg) or [] if r["rep"] in base and base[r["rep"]]["nominal_stmt_s"] > 0},
            )

    # 精确 MWU（对 static-b8，基于每重复 nominal 吞吐）
    mwu = {}
    base_vals = [r["nominal_stmt_s"] for r in runs.get(CONTROL) or []]
    for cfg in CFGS:
        if cfg == CONTROL:
            continue
        vals = [r["nominal_stmt_s"] for r in runs.get(cfg) or []]
        u, p, total = mwu_exact(vals, base_vals)
        mwu[cfg] = dict(U=u, p=p, total=total, n1=len(vals), n2=len(base_vals))

    # 输出 markdown
    lines = []
    lines.append("# W4-A 补充统计（意图窗口吞吐 / 配对对比 / 精确 MWU）\n")
    lines.append(f"- 实验根目录：`{root}`")
    lines.append(f"- 生成脚本：`scripts/w4_a_extra.py`（Python + numpy）")
    lines.append("- 口径 1（reported）：`statements / duration_sec`，即工具原始吞吐；长尾请求会拉长 duration，从而低估吞吐。")
    lines.append("- 口径 2（nominal）：`statements / (30s − 2s) = statements / 28s`，即设计测量窗口内的完成速率。")
    lines.append("- 分组：每组 n=5（adaptive-r5 为基础设施故障后补跑）；配对对比 = 同一 repetition 内「配置 nominal / static-b8 nominal」。\n")
    lines.append("## 1. 组级汇总\n")
    lines.append("| 配置 | n | nominal 吞吐（stmt/s，中位）[95% CI] | reported 吞吐（stmt/s，中位） | p50（ms） | p99（ms） | 错误数 | WAL 增长（MB） | Leader CPU（%） |")
    lines.append("|---|---:|---|---:|---:|---:|---:|---:|---:|")
    for cfg in CFGS:
        g = groups.get(cfg)
        if not g:
            continue
        ci = g["nominal_ci"]
        ci_s = f"[{ci[0]:.0f}, {ci[1]:.0f}]" if ci and ci[0] is not None else "-"
        cpu = f"{g['cpu_median']:.0f}" if g["cpu_median"] is not None else "-"
        lines.append(f"| {cfg} | {g['n']} | {g['nominal_median']:.0f} {ci_s} | {g['reported_median']:.0f} | "
                     f"{g['p50_median']/1000:.1f} | {g['p99_median']/1000:.1f} | {g['errors']} | {g['wal_median']:.0f} | {cpu} |")
    lines.append("\n## 2. 与 static-b8 的配对对比（同 repetition 内 nominal 吞吐比值）\n")
    lines.append("| 配置 | 中位比值 | 范围 | 各 repetition 比值（r1…r5） |")
    lines.append("|---|---:|---|---|")
    for cfg in CFGS:
        if cfg not in paired:
            continue
        p = paired[cfg]
        by = p["by_rep"]
        seq = ", ".join(f"r{k}={by[k]:.2f}×" for k in sorted(by))
        lines.append(f"| {cfg} | **{p['median']:.2f}×** | {p['min']:.2f}–{p['max']:.2f}× | {seq} |")
    lines.append("\n## 3. Mann–Whitney 精确置换检验（nominal 吞吐，vs static-b8）\n")
    lines.append("| 配置 | n（组/对照） | U | p（双侧精确） | 显著性 α=0.05 |")
    lines.append("|---|---|---:|---:|---|")
    for cfg in CFGS:
        if cfg not in mwu:
            continue
        m = mwu[cfg]
        sig = "显著" if m["p"] is not None and m["p"] < 0.05 else "不显著"
        p_s = f"{m['p']:.4f}" if m["p"] is not None else "-"
        lines.append(f"| {cfg} | {m['n1']}/{m['n2']} | {m['U']:.1f} | {p_s} | {sig} |")
    lines.append("\n## 4. 逐次运行明细（nominal 吞吐 / reported 吞吐 / p99）\n")
    lines.append("| 配置 | rep | nominal stmt/s | reported stmt/s | duration(s) | p50(ms) | p99(ms) | errors | WAL(MB) | CPU(%) |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
    for cfg in CFGS:
        for r in runs.get(cfg) or []:
            cpu = f"{r['cpu_pct']:.0f}" if r["cpu_pct"] is not None else "-"
            lines.append(f"| {cfg} | {r['rep']} | {r['nominal_stmt_s']:.0f} | {r['reported_stmt_s']:.0f} | "
                         f"{r['duration_sec']:.2f} | {r['p50_us']/1000:.1f} | {r['p99_us']/1000:.1f} | "
                         f"{r['errors']} | {r['wal_growth_mb']} | {cpu} |")
    md = "\n".join(lines) + "\n"
    md_path = os.path.join(outdir, "extra-a.md")
    with open(md_path, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(md)
    js_path = os.path.join(outdir, "extra-a.json")
    with open(js_path, "w", encoding="utf-8", newline="\n") as fh:
        json.dump(dict(groups=groups, paired=paired, mwu=mwu), fh, ensure_ascii=False, indent=2)
    print(f"[w4_a_extra] wrote {md_path}")
    print(f"[w4_a_extra] wrote {js_path}")
    print("\n组级汇总：")
    for cfg in CFGS:
        g = groups.get(cfg)
        if g:
            ci = g["nominal_ci"]
            print(f"  {cfg:12s} n={g['n']} nominal={g['nominal_median']:.0f} [{ci[0]:.0f},{ci[1]:.0f}] "
                  f"reported={g['reported_median']:.0f} p99={g['p99_median']/1000:.1f}ms")
    return 0


if __name__ == "__main__":
    sys.exit(main())
