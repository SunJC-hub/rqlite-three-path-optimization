#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""18_b_split_formal.py — 把 14/15 的原始输出拆成 B 原始版本/优化版本两份交付视图。

14_b_formal.sh / 15_b_lag_c32.sh 默认在一次运行里同时产出共享基线、router-orig*、router-opt*。
交付视图则要求：
  原始版本/结果/正式*      = 共享基线 + router-orig*
  优化版本/结果/正式*      = 共享基线 + router-opt*
本脚本完成拆分，默认把旧结果备份到 <raw>/_previous/；不修改 raw 原始目录。

用法：
  python 18_b_split_formal.py --raw <staging_root> --b <.../B_读取路径> [--reps 5]
其中 <staging_root>/b-formal 与 <staging_root>/b-lag-c32 为 14/15 的 OUTBASE。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
import sys
from pathlib import Path

SUITES = [
    ("b-formal", "正式"),
    ("b-lag-c32", "正式_c32"),
]


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def discover(raw: Path, reps: int):
    groups = {}
    for d in sorted(raw.iterdir()):
        if not d.is_dir():
            continue
        m = re.match(r"^(.+)-r(\d+)$", d.name)
        if not m:
            continue
        g, r = m.group(1), int(m.group(2))
        if not (d / "read.json").is_file():
            raise SystemExit(f"missing read.json in raw run: {d}")
        groups.setdefault(g, []).append((r, d))
    if not groups:
        raise SystemExit(f"no raw runs found under: {raw}")
    out = {}
    for g, runs in sorted(groups.items()):
        nums = sorted(r for r, _ in runs)
        if nums != list(range(1, reps + 1)):
            raise SystemExit(f"{raw.name}/{g}: expected reps 1..{reps}, got {nums}")
        out[g] = {r: d for r, d in runs}
    return out


def copy_group_dirs(groups, selected, target: Path, reps: int, raw: Path):
    for g in selected:
        for r in range(1, reps + 1):
            shutil.copytree(groups[g][r], target / f"{g}-r{r}")
    for p in sorted(raw.glob("preload-r*.json")):
        if p.is_file():
            shutil.copy2(p, target / p.name)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", required=True, type=Path, help="14/15 OUTBASE parent (contains b-formal, b-lag-c32)")
    ap.add_argument("--b", required=True, type=Path, help=".../B_读取路径")
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--no-backup", action="store_true", help="do not keep old version result dirs")
    args = ap.parse_args()
    raw_root: Path = args.raw.resolve()
    bdir: Path = args.b.resolve()
    manifest = {"raw": str(raw_root), "b": str(bdir), "reps": args.reps, "suites": {}}
    for raw_name, folder in SUITES:
        raw = raw_root / raw_name
        if not raw.is_dir():
            raise SystemExit(f"missing raw suite dir: {raw}")
        groups = discover(raw, args.reps)
        shared = sorted(g for g in groups if not (g.startswith("router-orig") or g.startswith("router-opt")))
        orig_only = sorted(g for g in groups if g.startswith("router-orig"))
        opt_only = sorted(g for g in groups if g.startswith("router-opt"))
        if not orig_only or not opt_only:
            raise SystemExit(f"{raw}: expected both router-orig* and router-opt* groups; got orig={orig_only}, opt={opt_only}")
        suite_info = {"shared": shared, "original": orig_only, "optimized": opt_only, "views": {}}
        for version, own in (("原始版本", orig_only), ("优化版本", opt_only)):
            target = bdir / version / "结果" / folder
            staging = target.with_name(folder + ".new")
            if staging.exists():
                shutil.rmtree(staging)
            staging.mkdir(parents=True)
            copy_group_dirs(groups, shared + own, staging, args.reps, raw)
            if (raw / "_runs.txt").is_file():
                shutil.copy2(raw / "_runs.txt", staging / "_runs.txt")
            # Back up old target, then swap staging in.
            if target.exists():
                if not args.no_backup:
                    backup = raw_root / "_previous" / version / folder
                    if backup.exists():
                        shutil.rmtree(backup)
                    backup.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copytree(target, backup)
                shutil.rmtree(target)
            staging.rename(target)
            runs = []
            for g in sorted(shared + own):
                for r in range(1, args.reps + 1):
                    d = target / f"{g}-r{r}"
                    runs.append({
                        "group": g,
                        "rep": r,
                        "read_sha256": sha256(d / "read.json"),
                        "files": len(list(d.iterdir())),
                    })
            suite_info["views"][version] = {"target": str(target), "groups": sorted(shared + own), "runs": runs}
            print(f"{raw_name} -> {version}/结果/{folder}: {len(shared + own)} groups, {len(runs)} runs")
        manifest["suites"][raw_name] = suite_info
    (raw_root / "_split-manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"wrote {raw_root / '_split-manifest.json'}")


if __name__ == "__main__":
    main()
