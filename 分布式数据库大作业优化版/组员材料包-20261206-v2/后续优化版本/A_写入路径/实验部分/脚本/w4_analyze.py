#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""W4 正式实验统计分析工具（rqlite 分布式数据库课程大作业）

本工具读取 A/B/C 三类实验的原始数据，输出可直接粘贴进课程报告的 Markdown 表格、
机器可读的 stats.json，以及中文图表（PNG）。纯 Python + numpy + matplotlib，
不依赖 scipy / pandas。

用法示例
--------
    # A 类：自适应批量（W3 验证 / W4 正式）
    python scripts/w4_analyze.py --results results/W4/A --mode a \\
        --groups static-b8,static-b32,static-b64,adaptive --reps 5 \\
        --outdir results/W4/A/analysis

    # B 类：路由 / 故障
    python scripts/w4_analyze.py --results results/W3/B-router --mode b \\
        --reps 3 --outdir results/analysis/w3-sample/B-router

    # C 类：快照策略（4 段 part-c*.csv 池化）
    python scripts/w4_analyze.py --results results/W3/C-formal --mode c \\
        --reps 3 --outdir results/analysis/w3-sample/C-formal

    # 自动发现分组、自动识别模式（输出到 <results>/analysis）
    python scripts/w4_analyze.py --results results/W4/C

目录约定
--------
--results 指向实验根目录，其下可以是任意一种布局：

1) 单目录即一次运行（W3 A/B 的布局）::

       <root>/static-b8/{summary.json, lat.csv, pidstat-leader.txt}
       <root>/adaptive/summary.json        # rqadapt，无 lat.csv

2) ``<组名>-r<重复号>/``（W3 B/C 的布局）::

       <root>/leader-r1/summary.json
       <root>/default-r1/part-c1.csv ... part-c4.csv / part-c*.json
       <root>/default-r1/{wal_bytes.txt, wal_peak_mb.txt, snapshots.txt,
                          snapshots-log.txt, rto_ms.txt}
       <root>/dynamic-r1/controller.json   # rqsnap 摘要（events 时间线）

3) 嵌套布局（W4 重复实验推荐）::

       <root>/<组名>/r<重复号>/{summary.json, ...}
       <root>/<数据集>/<组名>/r<重复号>/...

运行目录判定：含 summary.json，或含 part-c*.csv / part-c*.json。
组名 = 运行目录相对路径去掉末尾的 ``-rN / rN / runN / repN / 纯数字`` 后缀；
重复号 = 被去掉的后缀数字（无法识别时视为第 1 次重复）。

统计口径
--------
- 每次重复：吞吐（写 = statements/s，读 = requests/s）、p50/p99/p99.9/max、
  违规率（latency > SLO 的比例）；有 lat.csv / part-c*.csv 时从逐请求延迟重算
  （numpy 线性插值分位数），否则取 summary.json 中的字段；rqadapt 的违规率取
  summary 的 ``slo_violations / requests``。
- 组级：中位数、均值、bootstrap 95% CI（对每次重复的指标做 10000 次重采样）。
- 组间：双侧 Mann–Whitney U 检验，自行实现秩和 + 正态近似（含 ties 校正与
  连续性校正），effect size r = Z / sqrt(N)；样本量小时附精确置换 p
  （组合数 ≤ 50000 时计算）。
- C 类吞吐 = sum(statements) / sum(part duration)，不含 4 段之间的 sleep；
  p50/p99/max 由 4 段 CSV 池化后的逐请求延迟重算。
- C 类 ``快照次数`` 取 snapshots.txt（文件系统新增快照目录数），
  ``快照事件`` 取 controller.json 的 events 数；两者不一致时会给出数据问题提示。

输出
----
    <outdir>/tables.md          # 组级汇总、组间检验、数据问题、每重复明细、图表
    <outdir>/stats.json         # 机器可读全量结果（含每次重复的指标与检验细节）
    <outdir>/charts/*.png       # 中文图表，默认 300 dpi（--no-charts 可关闭）

matplotlib 默认从 ``tools/pydeps`` 加载（也可用环境变量 ``W4_PYDEPS`` 覆盖）；
中文字体优先使用 Microsoft YaHei。
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import re
import sys
from dataclasses import dataclass, field
from datetime import datetime
from fnmatch import fnmatch
from itertools import combinations
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple


PROG = "w4_analyze.py"
VERSION = "1.0"

# ---------------------------------------------------------------------------
# 依赖路径：matplotlib 在 tools/pydeps；numpy 随 Python 运行时或 pydeps 提供
# ---------------------------------------------------------------------------
_PROJ_ROOT = Path(__file__).resolve().parent.parent
_DEFAULT_PYDEPS = Path(r"D:\大作业\分布式数据库大作业\tools\pydeps")


def _pydeps_candidates() -> List[Path]:
    cands: List[Path] = []
    env = os.environ.get("W4_PYDEPS") or os.environ.get("PYDEPS_DIR")
    if env:
        cands.append(Path(env))
    cands.append(_PROJ_ROOT / "tools" / "pydeps")
    cands.append(_DEFAULT_PYDEPS)
    out: List[Path] = []
    seen = set()
    for cand in cands:
        try:
            key = str(cand.resolve())
        except OSError:
            key = str(cand)
        if key not in seen:
            seen.add(key)
            out.append(cand)
    return out


def _prepare_pydeps() -> Optional[str]:
    for cand in _pydeps_candidates():
        if cand.is_dir():
            path = str(cand)
            if path not in sys.path:
                sys.path.insert(0, path)
            return path
    return None


PYDEPS_DIR = _prepare_pydeps()

try:
    import numpy as np
except Exception as exc:  # pragma: no cover - 环境缺失时给出可读错误
    sys.stderr.write(f"错误：无法导入 numpy（{type(exc).__name__}: {exc}）。\n"
                     f"请使用课程约定的 Windows Python 运行时。\n")
    raise SystemExit(2)


_MPL_CACHE: Optional[Dict[str, Any]] = None
_MPL_ERROR: Optional[str] = None


def load_matplotlib() -> Optional[Dict[str, Any]]:
    """延迟加载 matplotlib（仅画图时需要），并注册中文字体。"""
    global _MPL_CACHE, _MPL_ERROR
    if _MPL_CACHE is not None or _MPL_ERROR is not None:
        return _MPL_CACHE
    try:
        import matplotlib
        matplotlib.use("Agg")
        from matplotlib import pyplot as plt
        from matplotlib import font_manager

        families: List[str] = []
        font_candidates = [
            (Path(r"C:\Windows\Fonts\msyh.ttc"), "Microsoft YaHei"),
            (Path(r"C:\Windows\Fonts\msyhbd.ttc"), "Microsoft YaHei"),
            (Path(r"C:\Windows\Fonts\simhei.ttf"), "SimHei"),
            (Path(r"C:\Windows\Fonts\simsun.ttc"), "SimSun"),
        ]
        for font_path, family in font_candidates:
            if font_path.is_file():
                try:
                    font_manager.fontManager.addfont(str(font_path))
                    if family not in families:
                        families.append(family)
                except Exception:
                    pass
        plt.rcParams["font.sans-serif"] = families + ["Microsoft YaHei", "SimHei", "DejaVu Sans"]
        plt.rcParams["axes.unicode_minus"] = False
        plt.rcParams["figure.dpi"] = 120
        plt.rcParams["savefig.facecolor"] = "white"
        _MPL_CACHE = {"plt": plt, "font_manager": font_manager, "families": families}
    except Exception as exc:
        _MPL_ERROR = f"{type(exc).__name__}: {exc}"
    return _MPL_CACHE


# ---------------------------------------------------------------------------
# 常量
# ---------------------------------------------------------------------------
BOOTSTRAP_RESAMPLES = 10000
BOOTSTRAP_SEED = 42
CI_LO, CI_HI = 2.5, 97.5
EXACT_MAX_COMBOS = 50000
MAX_TIMELINE_SUBPLOTS = 12
DEFAULT_DPI = 300

# 统计/汇总用到的指标（顺序即输出顺序）
SUMMARY_METRICS: List[str] = [
    "throughput",
    "requests_per_sec",
    "statements_per_sec",
    "p50_us",
    "p99_us",
    "p999_us",
    "max_us",
    "mean_us",
    "violation_rate_pct",
    "error_rate_pct",
    "leader_cpu_pct",
    "wal_peak_mb",
    "wal_last_mb",
    "snapshots",
    "snapshots_log",
    "snapshots_controller_events",
    "snapshot_duration_ms_sum",
    "rto_ms",
    "final_batch",
]

# 组间检验（与对照组）使用的指标
COMPARE_METRICS: Dict[str, List[str]] = {
    "a": ["throughput", "p99_us", "violation_rate_pct"],
    "b": ["throughput", "p99_us", "error_rate_pct", "leader_cpu_pct"],
    "c": ["throughput", "p99_us", "wal_peak_mb", "snapshots", "rto_ms"],
}

# tables.md 主表 "与对照的 p 值" 使用的主指标
PRIMARY_METRIC: Dict[str, str] = {"a": "throughput", "b": "throughput", "c": "p99_us"}

MODE_LABEL = {
    "a": "A 类（写入 / 自适应批量）",
    "b": "B 类（读取 / 路由）",
    "c": "C 类（快照调度）",
}

LATENCY_METRICS = {"p50_us", "p99_us", "p999_us", "max_us", "mean_us"}

METRIC_ZH: Dict[str, str] = {
    "throughput": "吞吐",
    "requests_per_sec": "QPS",
    "statements_per_sec": "成功吞吐",
    "p50_us": "p50",
    "p99_us": "p99",
    "p999_us": "p99.9",
    "max_us": "最大延迟",
    "mean_us": "均值延迟",
    "violation_rate_pct": "违规率",
    "error_rate_pct": "错误率",
    "leader_cpu_pct": "Leader CPU",
    "wal_peak_mb": "WAL 峰值",
    "wal_last_mb": "WAL 末值",
    "snapshots": "快照次数",
    "snapshots_log": "快照日志计数",
    "snapshots_controller_events": "快照事件",
    "snapshot_duration_ms_sum": "快照总耗时",
    "rto_ms": "RTO",
    "final_batch": "最终批量",
}

COLORS = ["#1f77b4", "#ff7f0e", "#2ca02c", "#d62728", "#9467bd", "#8c564b"]


class DataError(Exception):
    """可读的数据/配置错误。"""


# ---------------------------------------------------------------------------
# 基础格式化 / 数值工具
# ---------------------------------------------------------------------------
def _num(value: Any) -> Optional[float]:
    """把 JSON 里的数值（可能是字符串）转成有限 float，否则返回 None。"""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (int, float)):
        f = float(value)
        return f if math.isfinite(f) else None
    if isinstance(value, str):
        try:
            f = float(value.strip())
        except (TypeError, ValueError):
            return None
        return f if math.isfinite(f) else None
    return None


def _opt_int(value: Any) -> Optional[int]:
    f = _num(value)
    if f is None:
        return None
    return int(round(f))


def fmt_num(value: Any, nd: int = 2) -> str:
    f = _num(value)
    if f is None:
        return "—"
    if nd == 0:
        return f"{f:,.0f}"
    return f"{f:,.{nd}f}"


def fmt_int(value: Any) -> str:
    return fmt_num(value, 0)


def fmt_pct(value: Any, nd: int = 2) -> str:
    f = _num(value)
    if f is None:
        return "—"
    return f"{f:.{nd}f}%"


def fmt_p(value: Any) -> str:
    f = _num(value)
    if f is None:
        return "—"
    if f < 0.001:
        return "<0.001"
    return f"{f:.4f}"


def fmt_delta_pct(value: Any, base: Any) -> str:
    v, b = _num(value), _num(base)
    if v is None or b is None or b == 0:
        return "—"
    return f"{(v / b - 1.0) * 100.0:+.1f}%"


def _md_escape(text: str) -> str:
    return str(text).replace("|", "\\|")


def _rel(path: Path, root: Path) -> str:
    try:
        return os.path.relpath(str(path), str(root)).replace("\\", "/")
    except ValueError:
        return str(path)


# ---------------------------------------------------------------------------
# 文件读取
# ---------------------------------------------------------------------------
def load_json(path: Path) -> Any:
    try:
        with path.open("r", encoding="utf-8-sig") as fh:
            return json.load(fh)
    except Exception as exc:
        raise DataError(f"无法解析 JSON 文件 {path}: {type(exc).__name__}: {exc}") from exc


def read_int_file(path: Path) -> Optional[int]:
    try:
        text = path.read_text(encoding="utf-8-sig", errors="replace").strip()
    except OSError as exc:
        raise DataError(f"无法读取文件 {path}: {exc}") from exc
    if not text:
        return None
    m = re.search(r"-?\d+", text)
    if not m:
        return None
    return int(m.group(0))


def read_int_lines(path: Path) -> List[Optional[int]]:
    """读取每行一个整数的采样文件（如 wal_bytes.txt），非法行记为 None。"""
    try:
        text = path.read_text(encoding="utf-8-sig", errors="replace")
    except OSError as exc:
        raise DataError(f"无法读取文件 {path}: {exc}") from exc
    values: List[Optional[int]] = []
    for line in text.splitlines():
        s = line.strip()
        if not s:
            values.append(None)
            continue
        try:
            values.append(int(float(s)))
        except ValueError:
            values.append(None)
    return values


def read_lat_csv(path: Path) -> Tuple[List[float], List[str]]:
    """读取 rqlite rqload / rqadapt 的逐请求延迟 CSV。"""
    lats: List[float] = []
    statuses: List[str] = []
    try:
        fh = path.open("r", encoding="utf-8-sig", newline="")
    except OSError as exc:
        raise DataError(f"无法读取延迟 CSV {path}: {exc}") from exc
    try:
        reader = csv.DictReader(fh)
        if not reader.fieldnames:
            raise DataError(f"延迟 CSV 没有表头: {path}")
        for row in reader:
            raw = row.get("latency_us")
            if raw is None or str(raw).strip() == "":
                continue
            try:
                lat = float(raw)
            except ValueError:
                continue
            if not math.isfinite(lat):
                continue
            lats.append(lat)
            statuses.append(str(row.get("status") or "").strip())
    finally:
        fh.close()
    return lats, statuses


def find_part_files(run_dir: Path, suffix: str) -> List[Path]:
    def sort_key(p: Path) -> Tuple[int, str]:
        m = re.search(r"part-c(\d+)", p.name)
        return (int(m.group(1)) if m else 10 ** 9, p.name)

    return sorted((p for p in run_dir.glob(f"part-c*{suffix}") if p.is_file()), key=sort_key)


# ---------------------------------------------------------------------------
# 统计：百分位 / bootstrap CI / Mann–Whitney U
# ---------------------------------------------------------------------------
def percentile_summary(lats: Sequence[float], target_us: float) -> Optional[Dict[str, Any]]:
    """由逐请求延迟重算 p50/p99/p99.9/max 与违规率。"""
    arr = np.asarray([v for v in lats if _num(v) is not None], dtype=float)
    if arr.size == 0:
        return None
    p50, p99, p999 = np.percentile(arr, [50.0, 99.0, 99.9], method="linear")
    return {
        "lat_count": int(arr.size),
        "p50_us": float(p50),
        "p99_us": float(p99),
        "p999_us": float(p999),
        "max_us": float(np.max(arr)),
        "mean_us": float(np.mean(arr)),
        "violation_rate_pct": float(np.count_nonzero(arr > target_us)) / arr.size * 100.0,
    }


def bootstrap_median_ci(values: Sequence[float], resamples: int, seed: int) -> Dict[str, Any]:
    """组级中位数与 bootstrap 95% CI。n=1 时 CI 退化为单点。"""
    vals = [float(v) for v in values if _num(v) is not None]
    n = len(vals)
    if n == 0:
        return {}
    arr = np.asarray(vals, dtype=float)
    median = float(np.median(arr))
    if n == 1:
        lo = hi = median
        degenerate = True
    else:
        rng = np.random.default_rng(seed)
        idx = rng.integers(0, n, size=(resamples, n))
        medians = np.median(arr[idx], axis=1)
        lo, hi = [float(x) for x in np.percentile(medians, [CI_LO, CI_HI])]
        degenerate = bool(abs(hi - lo) < 1e-12)
    return {
        "n": n,
        "median": median,
        "mean": float(np.mean(arr)),
        "ci95": [lo, hi],
        "ci_degenerate": degenerate,
        "values": [float(v) for v in vals],
        "min": float(np.min(arr)),
        "max": float(np.max(arr)),
    }


def _average_ranks(data: np.ndarray) -> Tuple[np.ndarray, List[int]]:
    """返回平均秩（ties 取平均）和各 tie 组大小。"""
    n = data.size
    order = np.argsort(data, kind="mergesort")
    sorted_vals = data[order]
    ranks = np.empty(n, dtype=float)
    tie_sizes: List[int] = []
    i = 0
    while i < n:
        j = i
        while j + 1 < n and sorted_vals[j + 1] == sorted_vals[i]:
            j += 1
        ranks[order[i:j + 1]] = (i + j) / 2.0 + 1.0
        tie_sizes.append(j - i + 1)
        i = j + 1
    return ranks, tie_sizes


def mann_whitney_u(x: Sequence[float], y: Sequence[float]) -> Dict[str, Any]:
    """双侧 Mann–Whitney U（正态近似 + ties 校正 + 连续性校正）。

    样本量小时附带精确置换 p（仅当组合数 <= EXACT_MAX_COMBOS）。
    effect size r = Z / sqrt(N)（符号：正值表示组 x 的秩和更大）。
    """
    xs = [float(v) for v in x if _num(v) is not None]
    ys = [float(v) for v in y if _num(v) is not None]
    n1, n2 = len(xs), len(ys)
    if n1 == 0 or n2 == 0:
        return {
            "n1": n1, "n2": n2, "U": None, "p": None, "p_exact": None,
            "z": None, "effect_r": None, "tie_corrected": False,
            "note": "样本不足（n=0），无法检验",
        }
    combined = np.concatenate([np.asarray(xs, dtype=float), np.asarray(ys, dtype=float)])
    n_total = combined.size
    ranks, tie_sizes = _average_ranks(combined)
    r1 = float(np.sum(ranks[:n1]))
    u1 = r1 - n1 * (n1 + 1) / 2.0
    u2 = n1 * n2 - u1
    mu = n1 * n2 / 2.0

    tie_sum = sum(t ** 3 - t for t in tie_sizes)
    tie_corrected = any(t > 1 for t in tie_sizes)
    if n_total < 2:
        sigma2 = 0.0
    else:
        sigma2 = (n1 * n2 / 12.0) * ((n_total + 1) - tie_sum / (n_total * (n_total - 1)))

    if sigma2 <= 0:
        z = 0.0
        p = 1.0
    else:
        diff = u1 - mu
        cont = 0.5 if diff > 0 else (-0.5 if diff < 0 else 0.0)
        z = (diff - cont) / math.sqrt(sigma2)
        p = math.erfc(abs(z) / math.sqrt(2.0))

    effect_r = z / math.sqrt(n_total) if n_total > 0 else None

    p_exact: Optional[float] = None
    try:
        combos = math.comb(n_total, n1)
        if combos <= EXACT_MAX_COMBOS:
            ranks_list = ranks.tolist()
            observed = abs(u1 - mu)
            hits = 0
            total = 0
            base = n1 * (n1 + 1) / 2.0
            for combo in combinations(range(n_total), n1):
                u = sum(ranks_list[i] for i in combo) - base
                if abs(u - mu) >= observed - 1e-9:
                    hits += 1
                total += 1
            if total:
                p_exact = hits / total
    except Exception:
        p_exact = None

    return {
        "n1": n1,
        "n2": n2,
        "U": float(u1),
        "U_control": float(u2),
        "mu": float(mu),
        "z": float(z),
        "p": float(p),
        "p_exact": p_exact,
        "effect_r": float(effect_r) if effect_r is not None else None,
        "tie_corrected": bool(tie_corrected),
        "note": "two-sided Mann-Whitney U, normal approx with tie & continuity correction",
    }


# ---------------------------------------------------------------------------
# 数据结构
# ---------------------------------------------------------------------------
@dataclass
class RunRef:
    group: str
    rep: int
    path: Path
    rel: str


@dataclass
class Run:
    group: str
    rep: int
    path: Path
    rel: str
    layout: str                  # "summary" = summary.json 布局；"parts" = C 类 4 段布局
    mode_str: str
    is_read: bool
    metrics: Dict[str, Any] = field(default_factory=dict)
    lat_source: str = ""
    series: Dict[str, Any] = field(default_factory=dict)
    parts: List[Dict[str, Any]] = field(default_factory=list)
    context: Dict[str, Any] = field(default_factory=dict)
    inputs: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "group": self.group,
            "rep": self.rep,
            "dir": self.rel,
            "layout": self.layout,
            "mode": self.mode_str,
            "is_read": self.is_read,
            "latency_source": self.lat_source,
            "metrics": {k: to_builtin(v) for k, v in self.metrics.items() if v is not None},
            "parts": [to_builtin(p) for p in self.parts],
            "series": to_builtin(self.series),
            "context": to_builtin(self.context),
            "warnings": list(self.warnings),
            "inputs": list(self.inputs),
        }


@dataclass
class Group:
    name: str
    runs: List[Run]
    metrics: Dict[str, Dict[str, Any]] = field(default_factory=dict)

    @property
    def kind(self) -> str:
        if any(r.layout == "parts" for r in self.runs):
            return "c"
        if any(r.is_read for r in self.runs):
            return "b"
        return "a"

    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "kind": self.kind,
            "n": len(self.runs),
            "reps": sorted({r.rep for r in self.runs}),
            "runs": [r.to_dict() for r in sorted(self.runs, key=lambda r: (r.rep, r.rel))],
            "metrics": to_builtin(self.metrics),
        }


def to_builtin(obj: Any) -> Any:
    """把 numpy / Path / NaN 等对象转换为可 JSON 序列化的普通对象。"""
    if obj is None or isinstance(obj, (str, bool, int)):
        return obj
    if isinstance(obj, float):
        return obj if math.isfinite(obj) else None
    if isinstance(obj, np.bool_):
        return bool(obj)
    if isinstance(obj, np.integer):
        return int(obj)
    if isinstance(obj, np.floating):
        f = float(obj)
        return f if math.isfinite(f) else None
    if isinstance(obj, Path):
        return str(obj)
    if isinstance(obj, dict):
        return {str(k): to_builtin(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [to_builtin(v) for v in obj]
    return obj


# ---------------------------------------------------------------------------
# 运行目录发现
# ---------------------------------------------------------------------------
MAX_DISCOVERY_DEPTH = 5
_SKIP_DIR_NAMES = {"analysis", "charts", "__pycache__", "node_modules", ".git"}

_REP_SUFFIX_RE = re.compile(r"^(?P<base>.+?)[-_](?:r|run|rep)(?P<rep>\d+)$")
_REP_ONLY_RE = re.compile(r"^(?:r|run|rep)[-_]?(?P<rep>\d+)$")
_REP_NUM_RE = re.compile(r"^(?P<rep>\d+)$")


def has_run_files(run_dir: Path) -> bool:
    if (run_dir / "summary.json").is_file():
        return True
    # B 类场景把被测读负载保存为 read.json（而非 summary.json）
    if (run_dir / "read.json").is_file():
        return True
    if any(run_dir.glob("part-c*.csv")):
        return True
    if any(run_dir.glob("part-c*.json")):
        return True
    return False


def derive_group_rep(parts: Sequence[str], root_name: str) -> Tuple[str, int]:
    """由运行目录相对路径推导 (组名, 重复号)。

    - ``static-b8``            -> (static-b8, 1)
    - ``default-r2``           -> (default, 2)
    - ``500k/static-b8/r3``    -> (500k/static-b8, 3)
    - ``C-dynamic-v2/r1``      -> (C-dynamic-v2, 1)
    """
    if not parts:
        return root_name, 1
    seg = parts[-1]
    base: Optional[str] = None
    rep = 1
    matched_rep_only = False
    m = _REP_SUFFIX_RE.match(seg)
    if m:
        base = m.group("base")
        rep = int(m.group("rep"))
    else:
        m2 = _REP_ONLY_RE.match(seg)
        if m2:
            rep = int(m2.group("rep"))
            matched_rep_only = True
        else:
            m3 = _REP_NUM_RE.match(seg)
            if m3:
                rep = int(m3.group("rep"))
                matched_rep_only = True
    if base is not None:
        group_parts = list(parts[:-1]) + [base]
    elif matched_rep_only:
        group_parts = list(parts[:-1])
    else:
        group_parts = list(parts)
    name = "/".join(group_parts) if group_parts else root_name
    return name, rep


def discover_run_dirs(root: Path) -> List[RunRef]:
    """递归发现所有运行目录（含 run 文件的最小目录）。"""
    if has_run_files(root):
        return [RunRef(root.name, 1, root, root.name)]

    refs: List[RunRef] = []
    root_name = root.name

    def walk(directory: Path, depth: int) -> None:
        try:
            children = sorted(directory.iterdir(), key=lambda p: p.name.lower())
        except OSError as exc:
            raise DataError(f"无法列出目录 {directory}: {exc}") from exc
        for child in children:
            if not child.is_dir():
                continue
            if child.name.startswith(".") or child.name in _SKIP_DIR_NAMES:
                continue
            if has_run_files(child):
                rel = _rel(child, root)
                group, rep = derive_group_rep(rel.split("/"), root_name)
                refs.append(RunRef(group, rep, child, rel))
                continue
            if depth < MAX_DISCOVERY_DEPTH:
                walk(child, depth + 1)

    walk(root, 0)
    if not refs:
        raise DataError(
            f"在 {root} 下没有找到任何运行数据目录。\n"
            f"约定：运行目录需包含 summary.json，或 part-c*.csv / part-c*.json。"
        )
    refs.sort(key=lambda r: (_natural_key(r.group), r.rep, r.rel))
    return refs


def _natural_key(text: str) -> List[Tuple[int, Any]]:
    parts = re.split(r"(\d+)", text)
    return [(0, int(p)) if p.isdigit() else (1, p.lower()) for p in parts if p != ""]


def _a_group_key(name: str) -> Tuple[int, int, str]:
    last = name.split("/")[-1]
    m = re.search(r"(?:^|[-_])b(\d+)$", last)
    if m:
        return (0, int(m.group(1)), last)
    m2 = re.search(r"(\d+)$", last)
    if m2 and "static" in last.lower():
        return (0, int(m2.group(1)), last)
    if "adaptive" in name.lower():
        return (2, 0, last)
    return (1, 0, last)


def order_group_names(
    names: Sequence[str], mode: str, given_order: Optional[Sequence[str]] = None
) -> List[str]:
    if given_order:
        ordered = [n for n in given_order if n in names]
        for n in names:
            if n not in ordered:
                ordered.append(n)
        return ordered
    if mode == "a":
        return sorted(names, key=_a_group_key)
    return sorted(names, key=_natural_key)


def match_group_specs(spec: str, names: Sequence[str]) -> List[str]:
    hits = [n for n in names if n == spec or fnmatch(n.lower(), spec.lower())]
    if not hits:
        suffix = [n for n in names if n.split("/")[-1] == spec]
        if len(suffix) == 1:
            hits = suffix
    return hits


def select_group_names(
    all_names: Sequence[str], specs: Sequence[str], issues: List[str]
) -> List[str]:
    if not specs:
        return list(all_names)
    ordered: List[str] = []
    for spec in specs:
        hits = match_group_specs(spec, all_names)
        if not hits:
            issues.append(
                f"提示：--groups 项 '{spec}' 未匹配到任何分组（已忽略）。"
                f"可用分组：{', '.join(all_names)}"
            )
            continue
        for hit in hits:
            if hit not in ordered:
                ordered.append(hit)
    if not ordered:
        raise DataError(f"--groups 没有匹配到任何分组。可用分组：{', '.join(all_names)}")
    return ordered


def _match_one_group(name: str, names: Sequence[str]) -> Optional[str]:
    if name in names:
        return name
    hits = [n for n in names if fnmatch(n.lower(), name.lower())]
    if len(hits) == 1:
        return hits[0]
    if len(hits) > 1:
        raise DataError(f"对照组 '{name}' 匹配到多个分组：{', '.join(hits)}，请写全名。")
    suffix = [n for n in names if n.split("/")[-1] == name]
    if len(suffix) == 1:
        return suffix[0]
    if len(suffix) > 1:
        raise DataError(
            f"对照组 '{name}' 在多个数据集中同名：{', '.join(suffix)}；"
            f"请用 --control 指定完整组名（如 {suffix[0]}）。"
        )
    return None


def resolve_control(
    requested: Optional[str], names: Sequence[str], mode: str, issues: List[str]
) -> str:
    if not names:
        raise DataError("没有可分析的分组。")
    if requested:
        control = _match_one_group(requested, names)
        if not control:
            raise DataError(f"未找到对照组 '{requested}'。可用分组：{', '.join(names)}")
        return control
    defaults = {"a": "static-b8", "b": "leader", "c": "default"}
    default = defaults.get(mode, names[0])
    control = _match_one_group(default, names)
    if control:
        return control
    if mode == "a":
        for name in names:
            if name.split("/")[-1].startswith("static"):
                issues.append(
                    f"提示：未找到默认对照 static-b8，改用 {name} 作为对照（--control 可覆盖）。"
                )
                return name
    issues.append(
        f"提示：未找到默认对照组 {default}，使用第一组 {names[0]} 作为对照（--control 可覆盖）。"
    )
    return names[0]


# ---------------------------------------------------------------------------
# 解析：通用附加文件（pidstat / WAL / 快照 / RTO / controller / router-stats）
# ---------------------------------------------------------------------------
def _add_file(inputs: List[str], path: Path, root: Path) -> None:
    rel = _rel(path, root)
    if rel not in inputs:
        inputs.append(rel)


def parse_pidstat_cpu(path: Path) -> Tuple[Optional[float], Optional[str]]:
    """解析 Linux pidstat 输出的 Average 行 %CPU（列号按表头 %CPU 定位）。"""
    try:
        text = path.read_text(encoding="utf-8-sig", errors="replace")
    except OSError as exc:
        raise DataError(f"无法读取 pidstat 文件 {path}: {exc}") from exc
    lines = text.splitlines()
    cpu_idx = 7
    for line in lines:
        toks = line.split()
        if "%CPU" in toks:
            cpu_idx = toks.index("%CPU")
            break
    for line in lines:
        toks = line.split()
        if toks and toks[0] == "Average:":
            if len(toks) <= cpu_idx:
                return None, f"pidstat Average 行列数不足（{len(toks)} < {cpu_idx + 1}）"
            try:
                return float(toks[cpu_idx]), None
            except ValueError:
                return None, f"pidstat Average 行 %CPU 字段不是数值：{toks[cpu_idx]!r}"
    return None, "pidstat 输出缺少 Average 行，无法读取 %CPU"


def parse_extras(
    run_dir: Path,
    root: Path,
    metrics: Dict[str, Any],
    series: Dict[str, Any],
    inputs: List[str],
    warnings: List[str],
) -> None:
    # Leader CPU（pidstat）
    pidstat = run_dir / "pidstat-leader.txt"
    if pidstat.is_file():
        _add_file(inputs, pidstat, root)
        cpu, warn = parse_pidstat_cpu(pidstat)
        if cpu is not None:
            metrics["leader_cpu_pct"] = cpu
        if warn:
            warnings.append(warn)

    # WAL 字节采样
    wal = run_dir / "wal_bytes.txt"
    if wal.is_file():
        _add_file(inputs, wal, root)
        values = read_int_lines(wal)
        valid = [v for v in values if v is not None]
        if valid:
            maybe_peak = max(valid) / 1048576.0
            metrics["wal_peak_mb"] = round(maybe_peak, 3)
            metrics["wal_last_mb"] = round(valid[-1] / 1048576.0, 3)
            series["wal_mb"] = [None if v is None else round(v / 1048576.0, 4) for v in values]
            series["wal_interval_sec"] = 0.2
    wal_peak = run_dir / "wal_peak_mb.txt"
    if wal_peak.is_file():
        _add_file(inputs, wal_peak, root)
        value = read_int_file(wal_peak)
        if value is not None:
            if metrics.get("wal_peak_mb") is not None and abs(float(value) - metrics["wal_peak_mb"]) > 1.0:
                warnings.append(
                    f"wal_peak_mb.txt={value} MB 与 wal_bytes.txt 峰值 "
                    f"{metrics['wal_peak_mb']:.1f} MB 不一致"
                )
            metrics["wal_peak_mb"] = float(value)

    # 快照次数
    for filename, key in (("snapshots.txt", "snapshots"), ("snapshots-log.txt", "snapshots_log")):
        path = run_dir / filename
        if path.is_file():
            _add_file(inputs, path, root)
            value = read_int_file(path)
            if value is not None:
                metrics[key] = int(value)

    # RTO
    rto = run_dir / "rto_ms.txt"
    if rto.is_file():
        _add_file(inputs, rto, root)
        value = read_int_file(rto)
        if value is not None:
            metrics["rto_ms"] = float(value)

    # rqsnap controller（动态快照调度）
    controller = run_dir / "controller.json"
    if controller.is_file():
        _add_file(inputs, controller, root)
        data = load_json(controller)
        if isinstance(data, dict):
            events = data.get("events")
            if isinstance(events, list):
                events = [e for e in events if isinstance(e, dict)]
                metrics["snapshots_controller_events"] = len(events)
                duration_sum = 0.0
                for event in events:
                    dur = _num(event.get("snapshot_duration_ms"))
                    if dur is not None:
                        duration_sum += dur
                metrics["snapshot_duration_ms_sum"] = duration_sum
                series["controller_events"] = events
                series["controller_meta"] = {
                    "duration_sec": _num(data.get("duration_sec")),
                    "final_wal_mb": _num(data.get("final_wal_mb")),
                    "final_entries_since_snapshot": _opt_int(data.get("final_entries_since_snapshot")),
                    "soft_entries": _opt_int(data.get("soft_entries")),
                    "hard_entries": _opt_int(data.get("hard_entries")),
                    "hard_wal_mb": _opt_int(data.get("hard_wal_mb")),
                    "low_rate_entries_per_sec": _opt_int(data.get("low_rate_entries_per_sec")),
                    "min_interval_ms": _opt_int(data.get("min_interval_ms")),
                    "max_interval_ms": _opt_int(data.get("max_interval_ms")),
                }

    # B 类路由器统计
    router_stats = run_dir / "router-stats.json"
    if router_stats.is_file():
        _add_file(inputs, router_stats, root)
        data = load_json(router_stats)
        if isinstance(data, dict):
            replicas = []
            for rep in data.get("replicas") or []:
                if not isinstance(rep, dict):
                    continue
                replicas.append({
                    "addr": rep.get("addr"),
                    "hits": _opt_int(rep.get("hits")),
                    "errors": _opt_int(rep.get("errors")),
                    "healthy": bool(rep.get("healthy")),
                })
            series["router_stats"] = {
                "total": _opt_int(data.get("total")),
                "leader_hits": _opt_int(data.get("leader_hits")),
                "replica_hits": _opt_int(data.get("replica_hits")),
                "errors": _opt_int(data.get("errors")),
                "fallbacks": _opt_int(data.get("fallbacks")),
                "replicas": replicas,
            }

    # 快照事件数与文件系统快照目录数一致性（C 类动态策略常见差异）
    snapshots = metrics.get("snapshots")
    events_count = metrics.get("snapshots_controller_events")
    if snapshots is not None and events_count is not None and int(snapshots) != int(events_count):
        warnings.append(
            f"controller.json 记录 {int(events_count)} 次快照事件，但 snapshots.txt 只统计到 "
            f"{int(snapshots)} 个新增快照目录（两者不一致，报告中需说明口径）"
        )


def load_context(run_dir: Path, root: Path, inputs: List[str]) -> Dict[str, Any]:
    """读取 preload.json / interference.json 作为背景信息（可选）。"""
    context: Dict[str, Any] = {}
    seen = set()
    for folder in (run_dir, run_dir.parent):
        for filename, key in (("preload.json", "preload"), ("interference.json", "interference")):
            if key in seen:
                continue
            path = folder / filename
            if not path.is_file():
                continue
            try:
                data = load_json(path)
            except DataError:
                continue
            context[key] = {"file": _rel(path, root), "data": to_builtin(data)}
            _add_file(inputs, path, root)
            seen.add(key)
    return context


# ---------------------------------------------------------------------------
# 解析：summary.json 布局（A / B 类）
# ---------------------------------------------------------------------------
def parse_summary_run(ref: RunRef, root: Path, target_us: float) -> Run:
    run_dir = ref.path
    summary_path = run_dir / "summary.json"
    if not summary_path.is_file():
        # B 类场景：被测读负载保存为 read.json
        for cand in ("read.json", "rql.json", "result.json"):
            if (run_dir / cand).is_file():
                summary_path = run_dir / cand
                break
    summary = load_json(summary_path)
    if not isinstance(summary, dict):
        raise DataError(f"{summary_path.name} 不是 JSON 对象: {summary_path}")

    inputs: List[str] = []
    warnings: List[str] = []
    metrics: Dict[str, Any] = {}
    series: Dict[str, Any] = {}
    _add_file(inputs, summary_path, root)

    mode_str = str(summary.get("mode") or "")
    is_read = ("read" in mode_str.lower()) and ("write" not in mode_str.lower())

    for key in ("requests", "errors", "statements"):
        value = _opt_int(summary.get(key))
        if value is not None:
            metrics[key] = value
    duration = _num(summary.get("duration_sec"))
    if duration is not None:
        metrics["duration_sec"] = duration

    # 本次运行使用的 SLO 阈值（优先 summary 自带的 target_p99_us）
    run_target_us = _num(summary.get("target_p99_us")) or target_us
    metrics["target_p99_us"] = float(run_target_us)

    # 延迟字段：rqload 嵌套在 latency，rqadapt 为扁平字段
    nested = summary.get("latency") if isinstance(summary.get("latency"), dict) else None
    if nested:
        for key in ("p50_us", "p99_us", "p999_us", "max_us", "mean_us"):
            value = _num(nested.get(key))
            if value is not None:
                metrics[key] = value
        lat_count = _opt_int(nested.get("count"))
        if lat_count is not None:
            metrics["lat_count"] = lat_count
    else:
        for key in ("p50_us", "p99_us", "p999_us", "max_us"):
            value = _num(summary.get(key))
            if value is not None:
                metrics[key] = value

    # 逐请求延迟 CSV（若存在则重算分位数与违规率）
    lat_source = ""
    status_errors = 0
    csv_path = run_dir / "lat.csv"
    if csv_path.is_file():
        _add_file(inputs, csv_path, root)
        lats, statuses = read_lat_csv(csv_path)
        if lats:
            percentiles = percentile_summary(lats, run_target_us)
            if percentiles:
                metrics.update(percentiles)
                lat_source = "lat.csv（逐请求重算）"
                requests_count = _opt_int(metrics.get("requests"))
                if requests_count is not None and requests_count != percentiles["lat_count"]:
                    warnings.append(
                        f"lat.csv 行数 {percentiles['lat_count']} 与 summary.requests "
                        f"{requests_count} 不一致"
                    )
                # 新一代 rqload 把成功记为 200、失败记为 -1；旧 CSV 全为 0。
                # 因此成功状态集合为 {"", "0", "200"}，其余视为失败记录。
                status_errors = sum(1 for s in statuses if s not in ("", "0", "200"))
                if status_errors:
                    warnings.append(f"lat.csv 含 {status_errors} 条失败状态记录（status=-1/非 200）")
        else:
            warnings.append("lat.csv 为空或无法解析，改用 summary.json 的延迟字段")

    if not lat_source:
        if any(k in metrics for k in ("p50_us", "p99_us", "max_us")):
            lat_source = "summary.json"
        else:
            lat_source = "无延迟数据"
            warnings.append("既没有 lat.csv，也没有 summary 延迟字段")

    # 吞吐
    requests_per_sec = _num(summary.get("requests_per_sec"))
    statements_per_sec = _num(summary.get("statements_per_sec"))
    if requests_per_sec is not None:
        metrics["requests_per_sec"] = requests_per_sec
    if statements_per_sec is not None:
        metrics["statements_per_sec"] = statements_per_sec
    if is_read:
        throughput = requests_per_sec if requests_per_sec is not None else statements_per_sec
    else:
        throughput = statements_per_sec if statements_per_sec is not None else requests_per_sec
    if throughput is not None:
        metrics["throughput"] = throughput

    # 违规率：无 CSV 时用 rqadapt 的 slo_violations
    if "violation_rate_pct" not in metrics:
        slo = _opt_int(summary.get("slo_violations"))
        requests_count = _opt_int(metrics.get("requests"))
        if slo is not None and requests_count:
            metrics["violation_rate_pct"] = slo / requests_count * 100.0

    # 错误率
    errors = metrics.get("errors")
    requests_count = metrics.get("requests")
    if errors is not None and requests_count:
        metrics["error_rate_pct"] = float(errors) / requests_count * 100.0
        if errors:
            warnings.append(
                f"errors={errors}（错误率 {metrics['error_rate_pct']:.2f}%；"
                f"若为故障注入场景属预期）"
            )

    # 自适应批量特有
    final_batch = _num(summary.get("final_batch"))
    if final_batch is not None:
        metrics["final_batch"] = final_batch
    timeline = summary.get("timeline")
    if isinstance(timeline, list) and timeline:
        clean = [p for p in timeline if isinstance(p, dict)]
        if clean:
            series["timeline"] = clean
            _check_timeline_gaps(clean, warnings)
    if summary.get("min_batch") is not None:
        series["min_batch"] = _num(summary.get("min_batch"))
    if summary.get("max_batch") is not None:
        series["max_batch"] = _num(summary.get("max_batch"))

    parse_extras(run_dir, root, metrics, series, inputs, warnings)
    context = load_context(run_dir, root, inputs)

    return Run(
        group=ref.group,
        rep=ref.rep,
        path=run_dir,
        rel=ref.rel,
        layout="summary",
        mode_str=mode_str,
        is_read=is_read,
        metrics=metrics,
        lat_source=lat_source,
        series=series,
        context=context,
        inputs=inputs,
        warnings=warnings,
    )


def _check_timeline_gaps(timeline: Sequence[Dict[str, Any]], warnings: List[str]) -> None:
    times = [_num(p.get("t_ms")) for p in timeline]
    times = [t for t in times if t is not None]
    for prev, nxt in zip(times, times[1:]):
        if nxt - prev > 2000:
            warnings.append(
                f"timeline 在 t={prev:.0f}→{nxt:.0f} ms 出现 {(nxt - prev) / 1000.0:.1f} s "
                f"采样空档（可能为长停顿）"
            )


# ---------------------------------------------------------------------------
# 解析：C 类 4 段 part-c*.csv / part-c*.json 布局
# ---------------------------------------------------------------------------
def parse_parts_run(ref: RunRef, root: Path, target_us: float) -> Run:
    run_dir = ref.path
    inputs: List[str] = []
    warnings: List[str] = []
    metrics: Dict[str, Any] = {}
    series: Dict[str, Any] = {}
    parts: List[Dict[str, Any]] = []

    part_jsons = find_part_files(run_dir, ".json")
    part_csvs = find_part_files(run_dir, ".csv")
    part_summaries: List[Tuple[Path, Dict[str, Any]]] = []
    for path in part_jsons:
        _add_file(inputs, path, root)
        data = load_json(path)
        if not isinstance(data, dict):
            raise DataError(f"分段 summary 不是 JSON 对象: {path}")
        part_summaries.append((path, data))

    total_requests = 0
    total_errors = 0
    total_statements = 0
    total_duration = 0.0
    mode_str = ""
    for path, data in part_summaries:
        if not mode_str:
            mode_str = str(data.get("mode") or "")
        nested = data.get("latency") if isinstance(data.get("latency"), dict) else {}
        info = {
            "file": _rel(path, root),
            "requests": _opt_int(data.get("requests")),
            "errors": _opt_int(data.get("errors")),
            "statements": _opt_int(data.get("statements")),
            "duration_sec": _num(data.get("duration_sec")),
            "requests_per_sec": _num(data.get("requests_per_sec")),
            "statements_per_sec": _num(data.get("statements_per_sec")),
            "p50_us": _num(nested.get("p50_us")),
            "p99_us": _num(nested.get("p99_us")),
            "p999_us": _num(nested.get("p999_us")),
            "max_us": _num(nested.get("max_us")),
        }
        parts.append(info)
        if info["requests"] is not None:
            total_requests += int(info["requests"])
        if info["errors"] is not None:
            total_errors += int(info["errors"])
        if info["statements"] is not None:
            total_statements += int(info["statements"])
        if info["duration_sec"] is not None:
            total_duration += float(info["duration_sec"])

    metrics["requests"] = total_requests
    metrics["errors"] = total_errors
    metrics["statements"] = total_statements
    metrics["duration_sec"] = total_duration
    metrics["target_p99_us"] = float(target_us)

    is_read = ("read" in mode_str.lower()) and ("write" not in mode_str.lower())
    if total_duration > 0:
        metrics["throughput"] = (total_requests if is_read else total_statements) / total_duration
        metrics["requests_per_sec"] = total_requests / total_duration
        metrics["statements_per_sec"] = total_statements / total_duration
    if total_requests > 0:
        metrics["error_rate_pct"] = total_errors / total_requests * 100.0

    # 逐请求延迟：池化 4 段 CSV
    lat_arrays: List[np.ndarray] = []
    status_errors = 0
    for path in part_csvs:
        _add_file(inputs, path, root)
        lats, statuses = read_lat_csv(path)
        if lats:
            lat_arrays.append(np.asarray(lats, dtype=float))
        # 成功状态 {"", "0", "200"}，其余（-1/非 200）视为失败记录。
        status_errors += sum(1 for s in statuses if s not in ("", "0", "200"))
    if status_errors:
        warnings.append(f"part-c*.csv 含 {status_errors} 条失败状态记录（status=-1/非 200）")
    lat_source = ""
    if lat_arrays:
        pooled = np.concatenate(lat_arrays)
        percentiles = percentile_summary(pooled.tolist(), target_us)
        if percentiles:
            metrics.update(percentiles)
            lat_source = f"{len(lat_arrays)} 段 part-c*.csv（池化重算）"
            if total_requests and percentiles["lat_count"] != total_requests:
                warnings.append(
                    f"part-c*.csv 总行数 {percentiles['lat_count']} 与各段 requests 之和 "
                    f"{total_requests} 不一致"
                )
    else:
        # 无逐请求 CSV 时，用各段 summary 的加权近似值回退（并在报告中说明）
        weights = [float(p["requests"]) if p["requests"] else 1.0 for p in parts]
        for key in ("p50_us", "p99_us", "p999_us"):
            vals = [p[key] for p in parts if p[key] is not None]
            if vals:
                metrics[key] = float(np.average(vals, weights=weights[:len(vals)]))
        maxes = [p["max_us"] for p in parts if p["max_us"] is not None]
        if maxes:
            metrics["max_us"] = max(maxes)
        if total_requests:
            metrics["lat_count"] = total_requests
        lat_source = "part-c*.json（无 CSV，按段加权近似）"
        warnings.append("未找到 part-c*.csv 逐请求数据，分位数按各段 summary 加权近似回退")

    # 分段数检查（W3 约定每轮 4 段 bursty load）
    n_parts = max(len(part_jsons), len(part_csvs))
    if n_parts and n_parts != 4:
        warnings.append(f"本次运行只有 {n_parts} 段 part-c*（W3 约定为 4 段）")
    if len(part_jsons) != len(part_csvs):
        warnings.append(
            f"part-c*.json 数量 {len(part_jsons)} 与 part-c*.csv 数量 {len(part_csvs)} 不一致"
        )

    parse_extras(run_dir, root, metrics, series, inputs, warnings)
    context = load_context(run_dir, root, inputs)

    return Run(
        group=ref.group,
        rep=ref.rep,
        path=run_dir,
        rel=ref.rel,
        layout="parts",
        mode_str=mode_str,
        is_read=is_read,
        metrics=metrics,
        lat_source=lat_source,
        series=series,
        parts=parts,
        context=context,
        inputs=inputs,
        warnings=warnings,
    )


def parse_runs(refs: Sequence[RunRef], root: Path, target_us: float, issues: List[str]) -> List[Run]:
    runs: List[Run] = []
    for ref in refs:
        try:
            if find_part_files(ref.path, ".csv") or find_part_files(ref.path, ".json"):
                run = parse_parts_run(ref, root, target_us)
            else:
                run = parse_summary_run(ref, root, target_us)
        except DataError as exc:
            issues.append(f"[{ref.group} r{ref.rep}] 跳过运行：{exc}")
            continue
        for warning in run.warnings:
            issues.append(f"[{ref.group} r{ref.rep}] {warning}")
        runs.append(run)
    return runs


# ---------------------------------------------------------------------------
# 组级汇总 / 缺失重复 / 组间检验
# ---------------------------------------------------------------------------
def summarize_groups(groups: Sequence[Group], resamples: int, seed: int) -> None:
    for group in groups:
        group.metrics = {}
        for metric in SUMMARY_METRICS:
            values = [r.metrics.get(metric) for r in group.runs]
            desc = bootstrap_median_ci(values, resamples, seed)
            if desc:
                group.metrics[metric] = desc


def detect_missing_repeats(
    groups: Sequence[Group], reps_expected: Optional[int]
) -> List[Dict[str, Any]]:
    rows: List[Dict[str, Any]] = []
    for group in groups:
        reps = sorted(r.rep for r in group.runs)
        unique = sorted(set(reps))
        expected = int(reps_expected) if reps_expected else (max(unique) if unique else 0)
        missing = [i for i in range(1, expected + 1) if i not in unique]
        extra = [i for i in unique if i > expected]
        duplicate = len(unique) != len(reps)
        if missing or extra or duplicate or (expected and len(group.runs) != expected):
            rows.append({
                "group": group.name,
                "expected": expected,
                "found": len(group.runs),
                "reps": unique,
                "missing_reps": missing,
                "extra_reps": extra,
                "duplicate_rep": duplicate,
            })
    return rows


def build_comparisons(
    groups: Sequence[Group], control: str, mode: str
) -> Dict[str, Dict[str, Any]]:
    by_name = {g.name: g for g in groups}
    control_group = by_name.get(control)
    result: Dict[str, Dict[str, Any]] = {}
    for group in groups:
        entry: Dict[str, Any] = {"control": control, "metrics": {}}
        if group.name != control and control_group is not None:
            for metric in COMPARE_METRICS[mode]:
                group_values = [r.metrics.get(metric) for r in group.runs]
                control_values = [r.metrics.get(metric) for r in control_group.runs]
                x = [v for v in group_values if _num(v) is not None]
                y = [v for v in control_values if _num(v) is not None]
                if not x or not y:
                    continue
                result_mwu = mann_whitney_u(x, y)
                result_mwu["group_median"] = float(np.median([float(v) for v in x]))
                result_mwu["control_median"] = float(np.median([float(v) for v in y]))
                result_mwu["group_values"] = [float(v) for v in x]
                result_mwu["control_values"] = [float(v) for v in y]
                entry["metrics"][metric] = result_mwu
        result[group.name] = entry
    return result


# ---------------------------------------------------------------------------
# 展示与 Markdown 表格
# ---------------------------------------------------------------------------
def metric_display_name(metric: str, mode: str) -> str:
    if metric == "throughput":
        unit = "QPS" if mode == "b" else "stmt/s"
        return f"吞吐（{unit}）"
    return METRIC_ZH.get(metric, metric)


def display_metric_value(metric: str, value: Any, mode: str) -> str:
    f = _num(value)
    if f is None:
        return "—"
    if metric in LATENCY_METRICS:
        return fmt_num(f / 1000.0, 2)
    if metric in ("throughput", "requests_per_sec", "statements_per_sec"):
        return fmt_num(f, 0)
    if metric in ("violation_rate_pct", "error_rate_pct"):
        return fmt_pct(f)
    if metric in ("leader_cpu_pct",):
        return fmt_num(f, 1)
    if metric in ("wal_peak_mb", "wal_last_mb"):
        return fmt_num(f, 1)
    if metric in ("snapshots", "snapshots_log", "snapshots_controller_events", "final_batch"):
        # 计数类指标：中位数为 .5 时保留一位小数，避免显示值与 Δ 计算不一致
        if abs(f - round(f)) < 1e-9:
            return fmt_num(f, 0)
        return fmt_num(f, 1)
    if metric in ("rto_ms", "snapshot_duration_ms_sum"):
        return fmt_num(f, 0)
    return fmt_num(f, 2)


def ci_cell(group: Group, metric: str, mode: str) -> str:
    desc = group.metrics.get(metric)
    if not desc:
        return "—"
    median = display_metric_value(metric, desc.get("median"), mode)
    lo = display_metric_value(metric, (desc.get("ci95") or [None, None])[0], mode)
    hi = display_metric_value(metric, (desc.get("ci95") or [None, None])[1], mode)
    return f"{median} [{lo}, {hi}]"


def median_cell(group: Group, metric: str, mode: str) -> str:
    desc = group.metrics.get(metric)
    if not desc:
        return "—"
    return display_metric_value(metric, desc.get("median"), mode)


def delta_cell(group: Group, control_group: Optional[Group], metric: str) -> str:
    if control_group is None or group.name == control_group.name:
        return "—"
    gm = group.metrics.get(metric)
    cm = control_group.metrics.get(metric)
    if not gm or not cm:
        return "—"
    return fmt_delta_pct(gm.get("median"), cm.get("median"))


def mwu_p_cell(
    comparisons: Dict[str, Dict[str, Any]], group_name: str, control: str, metric: str
) -> str:
    if group_name == control:
        return "对照"
    comp = comparisons.get(group_name, {}).get("metrics", {}).get(metric)
    if not comp or comp.get("p") is None:
        return "—"
    text = fmt_p(comp.get("p"))
    if comp.get("p_exact") is not None:
        text += "†"
    return text


def mwu_r_cell(
    comparisons: Dict[str, Dict[str, Any]], group_name: str, control: str, metric: str
) -> str:
    if group_name == control:
        return "—"
    comp = comparisons.get(group_name, {}).get("metrics", {}).get(metric)
    if not comp or comp.get("effect_r") is None:
        return "—"
    return f"{comp['effect_r']:+.2f}"


def _render_table(headers: Sequence[str], aligns: Sequence[str], rows: Sequence[Sequence[str]]) -> List[str]:
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join(aligns) + "|"]
    for row in rows:
        lines.append("| " + " | ".join(str(cell) for cell in row) + " |")
    return lines


def build_main_table(
    groups: Sequence[Group],
    comparisons: Dict[str, Dict[str, Any]],
    control: str,
    mode: str,
    target_ms: float,
) -> List[str]:
    control_group = next((g for g in groups if g.name == control), None)

    def has(metric: str) -> bool:
        return any(metric in g.metrics for g in groups)

    cols: List[Tuple[str, str, Any]] = []

    def add(header: str, align: str, fn: Any) -> None:
        cols.append((header, align, fn))

    unit = "QPS" if mode == "b" else "stmt/s"
    add("组名", "---", lambda g: _md_escape(g.name))
    add("n", "---:", lambda g: str(len(g.runs)))
    add(f"吞吐中位数（{unit}）[95% CI]", "---", lambda g: ci_cell(g, "throughput", mode))
    add("p50（ms）", "---:", lambda g: median_cell(g, "p50_us", mode))
    add("p99（ms）", "---:", lambda g: median_cell(g, "p99_us", mode))
    if has("p999_us"):
        add("p99.9（ms）", "---:", lambda g: median_cell(g, "p999_us", mode))
    if mode == "c" and has("max_us"):
        add("最大（ms）", "---:", lambda g: median_cell(g, "max_us", mode))
    if mode == "b":
        if has("error_rate_pct"):
            error_rates = [
                (g.metrics.get("error_rate_pct") or {}).get("median", 0.0) for g in groups
            ]
            if any(v and v > 0 for v in error_rates):
                add("成功 QPS", "---:", lambda g: median_cell(g, "statements_per_sec", mode))
            add("错误率", "---:", lambda g: median_cell(g, "error_rate_pct", mode))
    elif has("violation_rate_pct"):
        add(f"违规率（>{target_ms:g} ms）", "---:", lambda g: median_cell(g, "violation_rate_pct", mode))
    if has("leader_cpu_pct"):
        add("Leader CPU（%）", "---:", lambda g: median_cell(g, "leader_cpu_pct", mode))
    if has("wal_peak_mb"):
        add("WAL 峰值（MB）", "---:", lambda g: median_cell(g, "wal_peak_mb", mode))
    if mode == "c":
        if has("snapshots"):
            add("快照次数（目录）", "---:", lambda g: median_cell(g, "snapshots", mode))
        if has("snapshots_controller_events"):
            add("快照事件（controller）", "---:", lambda g: median_cell(g, "snapshots_controller_events", mode))
        if has("rto_ms"):
            add("RTO（ms）", "---:", lambda g: median_cell(g, "rto_ms", mode))
    add(f"Δ吞吐（vs {control}）", "---:", lambda g: delta_cell(g, control_group, "throughput"))
    add(f"Δp99（vs {control}）", "---:", lambda g: delta_cell(g, control_group, "p99_us"))
    primary = PRIMARY_METRIC[mode]
    add(f"p（Mann–Whitney，主指标：{METRIC_ZH[primary]}）", "---:", lambda g: mwu_p_cell(comparisons, g.name, control, primary))
    add("效应量 r", "---:", lambda g: mwu_r_cell(comparisons, g.name, control, primary))

    headers = [c[0] for c in cols]
    aligns = [c[1] for c in cols]
    rows = [[c[2](g) for c in cols] for g in groups]
    return _render_table(headers, aligns, rows)


def build_comparison_table(
    groups: Sequence[Group],
    comparisons: Dict[str, Dict[str, Any]],
    control: str,
    mode: str,
) -> List[str]:
    headers = [
        "组", "指标", "n（组/对照）", "U（组）", "p（正态近似）", "p（精确置换）",
        "Z", "效应量 r", "组中位数", "对照中位数", "变化", "α=0.05",
    ]
    aligns = ["---", "---", "---:", "---:", "---:", "---:", "---:", "---:", "---:", "---:", "---:", "---"]
    rows: List[List[str]] = []
    for group in groups:
        if group.name == control:
            continue
        entry = comparisons.get(group.name, {})
        for metric in COMPARE_METRICS[mode]:
            comp = entry.get("metrics", {}).get(metric)
            if not comp:
                continue
            p_value = comp.get("p")
            if p_value is None:
                conclusion = "—"
            elif p_value < 0.05:
                conclusion = "**显著**"
            else:
                conclusion = "不显著"
            exact = comp.get("p_exact")
            rows.append([
                _md_escape(group.name),
                metric_display_name(metric, mode),
                f"{comp['n1']}/{comp['n2']}",
                fmt_num(comp.get("U"), 1),
                fmt_p(p_value),
                fmt_p(exact) if exact is not None else "—",
                fmt_num(comp.get("z"), 2),
                f"{comp['effect_r']:+.2f}" if comp.get("effect_r") is not None else "—",
                display_metric_value(metric, comp.get("group_median"), mode),
                display_metric_value(metric, comp.get("control_median"), mode),
                fmt_delta_pct(comp.get("group_median"), comp.get("control_median")),
                conclusion,
            ])
    if not rows:
        return ["（仅一个分组或各指标均无有效数据，未进行组间检验。）"]
    return _render_table(headers, aligns, rows)


def build_rep_table(groups: Sequence[Group], mode: str) -> List[str]:
    def has(metric: str) -> bool:
        return any(metric in run.metrics for g in groups for run in g.runs)

    cols: List[Tuple[str, str, Any]] = []

    def add(header: str, align: str, fn: Any) -> None:
        cols.append((header, align, fn))

    unit = "QPS" if mode == "b" else "stmt/s"
    add("组", "---", lambda r: _md_escape(r.group))
    add("重复", "---:", lambda r: str(r.rep))
    add("目录", "---", lambda r: f"`{r.rel}`")
    add(f"吞吐（{unit}）", "---:", lambda r: display_metric_value("throughput", r.metrics.get("throughput"), mode))
    add("p50（ms）", "---:", lambda r: display_metric_value("p50_us", r.metrics.get("p50_us"), mode))
    add("p99（ms）", "---:", lambda r: display_metric_value("p99_us", r.metrics.get("p99_us"), mode))
    if has("p999_us"):
        add("p99.9（ms）", "---:", lambda r: display_metric_value("p999_us", r.metrics.get("p999_us"), mode))
    if mode == "c" and has("max_us"):
        add("最大（ms）", "---:", lambda r: display_metric_value("max_us", r.metrics.get("max_us"), mode))
    if mode == "b":
        if has("error_rate_pct"):
            add("错误率", "---:", lambda r: display_metric_value("error_rate_pct", r.metrics.get("error_rate_pct"), mode))
        if has("statements_per_sec") and mode == "b":
            add("成功 QPS", "---:", lambda r: display_metric_value("statements_per_sec", r.metrics.get("statements_per_sec"), mode))
    elif has("violation_rate_pct"):
        add("违规率", "---:", lambda r: display_metric_value("violation_rate_pct", r.metrics.get("violation_rate_pct"), mode))
    if has("leader_cpu_pct"):
        add("Leader CPU（%）", "---:", lambda r: display_metric_value("leader_cpu_pct", r.metrics.get("leader_cpu_pct"), mode))
    if has("wal_peak_mb"):
        add("WAL 峰值（MB）", "---:", lambda r: display_metric_value("wal_peak_mb", r.metrics.get("wal_peak_mb"), mode))
    if mode == "c":
        if has("snapshots"):
            add("快照次数（目录）", "---:", lambda r: display_metric_value("snapshots", r.metrics.get("snapshots"), mode))
        if has("snapshots_controller_events"):
            add("快照事件", "---:", lambda r: display_metric_value("snapshots_controller_events", r.metrics.get("snapshots_controller_events"), mode))
        if has("rto_ms"):
            add("RTO（ms）", "---:", lambda r: display_metric_value("rto_ms", r.metrics.get("rto_ms"), mode))
    add("分位来源", "---", lambda r: r.lat_source or "—")

    rows: List[List[str]] = []
    for group in groups:
        for run in sorted(group.runs, key=lambda r: (r.rep, r.rel)):
            rows.append([c[2](run) for c in cols])
    headers = [c[0] for c in cols]
    aligns = [c[1] for c in cols]
    return _render_table(headers, aligns, rows)


def build_issue_section(
    missing: Sequence[Dict[str, Any]], issues: Sequence[str]
) -> List[str]:
    lines = ["## 3. 缺失重复、数据问题与计算说明", ""]
    if missing:
        lines.append("### 3.1 缺失 / 重复的重复次数")
        lines.append("")
        for row in missing:
            reasons: List[str] = []
            if row.get("missing_reps"):
                reasons.append("缺失 r" + ", r".join(str(x) for x in row["missing_reps"]))
            if row.get("extra_reps"):
                reasons.append("额外 r" + ", r".join(str(x) for x in row["extra_reps"]))
            if row.get("duplicate_rep"):
                reasons.append("重复号重复")
            detail = "；".join(reasons) if reasons else "数量与期望不一致"
            lines.append(
                f"- 组 `{row['group']}`：期望 {row['expected']} 次重复，实际 {row['found']} 次（{detail}）"
            )
        lines.append("")
    deduped: List[str] = []
    seen = set()
    for item in issues:
        if item not in seen:
            seen.add(item)
            deduped.append(item)
    if deduped:
        lines.append("### 3.2 数据问题与提示")
        lines.append("")
        for item in deduped:
            lines.append(f"- {item}")
        lines.append("")
    if not missing and not deduped:
        lines.append("- 未发现缺失重复或数据问题。")
        lines.append("")
    lines.append(
        "> 说明：n 很小（W3 验证数据每组 1–2 次）时 bootstrap CI 与 Mann–Whitney 检验"
        "的功效有限，结论只用于验证脚本流程；W4 正式实验请保证每组 ≥5 次重复。"
    )
    lines.append("")
    return lines


def build_charts_section(charts: Sequence[Dict[str, str]]) -> List[str]:
    lines = ["## 5. 图表", ""]
    if not charts:
        lines.append("未生成图表（--no-charts，或 matplotlib 不可用）。")
        lines.append("")
        return lines
    for idx, chart in enumerate(charts, 1):
        lines.append(f"### 5.{idx} {chart['caption']}")
        lines.append("")
        lines.append(f"![{chart['caption']}]({chart['file']})")
        lines.append("")
    return lines


def write_tables_md(
    path: Path,
    meta: Dict[str, Any],
    groups: Sequence[Group],
    comparisons: Dict[str, Dict[str, Any]],
    missing: Sequence[Dict[str, Any]],
    issues: Sequence[str],
    charts: Sequence[Dict[str, str]],
) -> None:
    mode = meta["mode"]
    target_ms = meta["target_ms"]
    control = meta["control"]
    lines: List[str] = []
    lines.append(f"# W4 实验统计分析报告（{MODE_LABEL[mode]}）")
    lines.append("")
    lines.append("> 本文件由 `scripts/w4_analyze.py` 自动生成；所有数值均来自实验原始数据文件，未做人工修改。")
    lines.append("")
    lines.append("## 0. 运行信息")
    lines.append("")
    lines.append(f"- 实验根目录：`{meta['results_dir']}`")
    lines.append(f"- 输出目录：`{meta['outdir']}`")
    lines.append(f"- 分析模式：{MODE_LABEL[mode]}（`--mode {mode}`，识别自数据布局）")
    group_desc = "、".join(f"`{g.name}`（n={len(g.runs)}）" for g in groups)
    lines.append(f"- 分组：{group_desc}")
    lines.append(f"- 总运行次数：{sum(len(g.runs) for g in groups)}")
    lines.append(f"- 主指标：{metric_display_name(PRIMARY_METRIC[mode], mode)}")
    if mode == "b":
        lines.append("- SLO 阈值：不适用（B 类为读延迟，主表不统计违规率）")
    else:
        lines.append(f"- SLO 阈值：p99 = {target_ms:g} ms（来源：{meta['target_source']}）")
    lines.append(f"- 对照组：`{control}`")
    lines.append(
        f"- 组级统计：中位数；bootstrap 95% CI（{meta['resamples']} 次重采样，"
        f"seed={meta['seed']}，百分位法）"
    )
    lines.append(
        "- 组间检验：双侧 Mann–Whitney U（秩和 + 正态近似 + ties 校正 + 连续性校正），"
        "effect size r = Z / √N；样本量小时附精确置换 p（组合数 ≤ 50000，表中 † 标记）"
    )
    lines.append(f"- 图表：`charts/` 下 {len(charts)} 张（300 dpi，中文字体 Microsoft YaHei）")
    lines.append("")
    lines.append("### 计算口径")
    lines.append("")
    if mode == "b":
        lines.append("- 吞吐 = `requests_per_sec`（QPS，含失败请求）；`成功 QPS` 取 `statements_per_sec`。")
    elif mode == "c":
        lines.append(
            "- 吞吐 = Σstatements / Σ(4 段 part duration)，不含 4 段之间的 sleep；"
            "分位数为 4 段 part-c*.csv 池化后按逐请求延迟重算。"
        )
    else:
        lines.append("- 吞吐 = `statements_per_sec`（stmt/s）。")
    lines.append(
        "- 有 lat.csv / part-c*.csv 时，p50/p99/p99.9/max 与违规率由逐请求延迟重算"
        "（numpy 线性插值分位数）；否则取 summary.json 字段。"
    )
    if mode == "a":
        lines.append(
            "- rqadapt（自适应）无 lat.csv：分位数取 summary 字段，违规率取 "
            "`slo_violations / requests`，阈值优先用 summary 的 `target_p99_us`。"
        )
    lines.append(
        "- 违规率 = 延迟 > SLO 阈值的请求数 / 有效请求数；错误率 = errors / requests。"
    )
    lines.append(
        "- C 类：`快照次数（目录）` 取 snapshots.txt，`快照事件（controller）` 取 "
        "controller.json 的 events 数，两者口径不同，报告中需说明。"
    )
    lines.append("")
    lines.append("## 1. 组级汇总")
    lines.append("")
    lines.append(
        "> 主表各列：组名 / n / 吞吐中位数 [bootstrap 95% CI] / p50（ms）/ p99（ms）/ "
        "违规率或错误率与可选指标 / 与对照组的 p 值（主指标）；可选列仅在数据具备时才出现。"
    )
    lines.append("")
    lines.extend(build_main_table(groups, comparisons, control, mode, target_ms))
    lines.append("")
    if any(comp.get("p_exact") is not None for entry in comparisons.values() for comp in entry.get("metrics", {}).values()):
        lines.append("> † 表示样本量小、已计算精确置换 p（详见 §2）。")
        lines.append("")
    lines.append("## 2. 与对照组的 Mann–Whitney U 检验")
    lines.append("")
    lines.append(f"对照组：`{control}`。检验基于每次重复的指标值（非 bootstrap 样本）。")
    lines.append("")
    lines.extend(build_comparison_table(groups, comparisons, control, mode))
    lines.append("")
    lines.extend(build_issue_section(missing, issues))
    lines.append("## 4. 每重复明细")
    lines.append("")
    lines.extend(build_rep_table(groups, mode))
    lines.append("")
    lines.extend(build_charts_section(charts))
    lines.append("---")
    lines.append("")
    lines.append(f"由 `scripts/{PROG}` v{VERSION} 生成于 {meta['generated_at']}。")
    lines.append("")

    path.write_text("\n".join(lines), encoding="utf-8")


# ---------------------------------------------------------------------------
# 图表
# ---------------------------------------------------------------------------
def _fig_footnote(plt: Any, fig: Any, groups: Sequence[Group], extra: Optional[str] = None) -> None:
    notes: List[str] = []
    n1 = [g.name for g in groups if len(g.runs) == 1]
    if n1:
        notes.append("n=1 的组 bootstrap 95% CI 退化为单点：" + "、".join(n1))
    if extra:
        notes.append(extra)
    if notes:
        fig.text(0.005, 0.005, "；".join(notes), fontsize=6.5, color="#666666", ha="left", va="bottom")


def _fig_save(plt: Any, fig: Any, path: Path, dpi: int) -> None:
    fig.savefig(path, dpi=dpi, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def _style_axes(ax: Any) -> None:
    ax.grid(axis="y", alpha=0.25, linestyle="--")
    ax.set_axisbelow(True)


def _set_group_ticks(ax: Any, labels: Sequence[str]) -> None:
    n = len(labels)
    longest = max((len(str(x)) for x in labels), default=0)
    rotate = 0 if (n <= 5 and longest <= 12) else 20
    ax.set_xticks(np.arange(n))
    ax.set_xticklabels(
        [str(x) for x in labels],
        rotation=rotate,
        ha="right" if rotate else "center",
        fontsize=9,
    )


def _annotate_values(ax: Any, xs: Sequence[float], values: Sequence[float], labels: Sequence[str], fontsize: int = 8) -> None:
    for x, value, label in zip(xs, values, labels):
        if value is None or not math.isfinite(float(value)):
            continue
        ax.annotate(
            label,
            (x, value),
            textcoords="offset points",
            xytext=(0, 4),
            ha="center",
            fontsize=fontsize,
        )


def bar_ci_chart(
    plt: Any,
    path: Path,
    groups: Sequence[Group],
    metric: str,
    mode: str,
    control: str,
    title: str,
    ylabel: str,
    dpi: int,
) -> bool:
    usable = [g for g in groups if g.metrics.get(metric)]
    if not usable:
        return False
    labels = [g.name for g in usable]
    descs = [g.metrics[metric] for g in usable]
    # 延迟类指标统一换算成 ms 作图（与表头/注释单位一致）
    scale = 0.001 if metric in LATENCY_METRICS else 1.0
    medians = [float(d["median"]) * scale for d in descs]
    lows = [float(d["ci95"][0]) * scale for d in descs]
    highs = [float(d["ci95"][1]) * scale for d in descs]
    raw_medians = [float(d["median"]) for d in descs]
    xs = np.arange(len(usable))

    fig, ax = plt.subplots(figsize=(max(7.0, 1.15 * len(usable) + 4.5), 4.6))
    colors = [COLORS[1] if g.name == control else COLORS[0] for g in usable]
    ax.bar(xs, medians, color=colors, edgecolor="black", linewidth=0.6, width=0.62)
    ax.errorbar(
        xs,
        medians,
        yerr=[np.array(medians) - np.array(lows), np.array(highs) - np.array(medians)],
        fmt="none",
        ecolor="#333333",
        capsize=4,
        elinewidth=1.0,
    )
    labels_txt = [display_metric_value(metric, value, mode) for value in raw_medians]
    _annotate_values(ax, xs, highs, labels_txt)
    _set_group_ticks(ax, labels)
    ax.set_ylabel(ylabel)
    ax.set_title(title, fontsize=12)
    ax.margins(y=0.18)
    _style_axes(ax)
    if control in labels:
        ax.annotate(
            "橙色 = 对照组",
            xy=(0.01, 0.96),
            xycoords="axes fraction",
            fontsize=8,
            color="#666666",
        )
    missing = [g.name for g in groups if not g.metrics.get(metric)]
    extra = ("未展示缺少该指标的组：" + "、".join(missing)) if missing else None
    _fig_footnote(plt, fig, usable, extra)
    fig.tight_layout()
    _fig_save(plt, fig, path, dpi)
    return True


def latency_quantile_chart(
    plt: Any,
    path: Path,
    groups: Sequence[Group],
    mode: str,
    dpi: int,
    title: str,
) -> bool:
    quantiles = [m for m in ("p50_us", "p99_us", "p999_us", "max_us") if any(m in g.metrics for g in groups)]
    if not quantiles:
        return False
    usable = [g for g in groups if any(m in g.metrics for m in quantiles)]
    labels = [g.name for g in usable]
    x = np.arange(len(usable))
    series_values: List[np.ndarray] = []
    all_values: List[float] = []
    for metric in quantiles:
        values = np.array([
            (g.metrics[metric]["median"] / 1000.0) if metric in g.metrics else np.nan
            for g in usable
        ], dtype=float)
        series_values.append(values)
        all_values.extend([float(v) for v in values if math.isfinite(float(v)) and v > 0])
    if not all_values:
        return False
    bottom = min(all_values) / 10.0
    fig, ax = plt.subplots(figsize=(max(8.0, 1.25 * len(usable) + 4.5), 5.0))
    width = 0.8 / len(quantiles)
    quantile_names = {"p50_us": "p50", "p99_us": "p99", "p999_us": "p99.9", "max_us": "max"}
    for idx, (metric, values) in enumerate(zip(quantiles, series_values)):
        offsets = x + (idx - (len(quantiles) - 1) / 2.0) * width
        heights = np.where(np.isfinite(values), values - bottom, np.nan)
        ax.bar(
            offsets,
            heights,
            width=width,
            bottom=bottom,
            label=quantile_names[metric],
            color=COLORS[idx % len(COLORS)],
            edgecolor="black",
            linewidth=0.4,
        )
        for xi, value in zip(offsets, values):
            if math.isfinite(float(value)) and value > 0:
                ax.annotate(
                    fmt_num(value, 2),
                    (xi, value),
                    textcoords="offset points",
                    xytext=(0, 2),
                    ha="center",
                    fontsize=6,
                    rotation=90,
                )
    ax.set_yscale("log")
    ax.set_ylim(bottom=bottom * 0.8)
    _set_group_ticks(ax, labels)
    ax.set_ylabel("延迟（ms，对数轴）")
    ax.set_title(title, fontsize=12)
    ax.legend(fontsize=8, loc="upper left", framealpha=0.9)
    ax.grid(axis="y", alpha=0.2, linestyle="--", which="both")
    _fig_footnote(plt, fig, usable)
    fig.tight_layout()
    _fig_save(plt, fig, path, dpi)
    return True


def _break_gaps(
    xs: Sequence[float], ys: Sequence[float], threshold: float
) -> Tuple[List[float], List[float]]:
    """在采样空档处插入 NaN，避免把长停顿画成一条直线。"""
    out_x: List[float] = []
    out_y: List[float] = []
    previous_x: Optional[float] = None
    for x, y in zip(xs, ys):
        if previous_x is not None and (x - previous_x) > threshold:
            out_x.append((previous_x + x) / 2.0)
            out_y.append(float("nan"))
        out_x.append(float(x))
        out_y.append(float(y))
        previous_x = x
    return out_x, out_y


def adaptive_timeline_chart(
    plt: Any, path: Path, groups: Sequence[Group], target_ms: float, dpi: int
) -> bool:
    runs: List[Run] = []
    for group in groups:
        for run in sorted(group.runs, key=lambda r: (r.rep, r.rel)):
            if run.series.get("timeline"):
                runs.append(run)
    if not runs:
        return False
    runs = runs[:MAX_TIMELINE_SUBPLOTS]
    n = len(runs)
    cols = min(3, n)
    rows = math.ceil(n / cols)
    fig, axes = plt.subplots(
        rows, cols, figsize=(4.3 * cols, 3.05 * rows + 0.4), squeeze=False
    )
    for idx, run in enumerate(runs):
        ax = axes[idx // cols][idx % cols]
        ax2 = ax.twinx()
        timeline = run.series["timeline"]
        times = [(_num(p.get("t_ms")) or 0.0) / 1000.0 for p in timeline]
        batch = [float("nan") if _num(p.get("batch")) is None else float(_num(p.get("batch"))) for p in timeline]
        p99 = [float("nan") if _num(p.get("p99_us")) is None else float(_num(p.get("p99_us"))) / 1000.0 for p in timeline]
        batch_x, batch_y = _break_gaps(times, batch, 1.0)
        p99_x, p99_y = _break_gaps(times, p99, 1.0)
        ax.step(batch_x, batch_y, where="post", color=COLORS[0], linewidth=1.2, label="批量")
        ax2.plot(p99_x, p99_y, color=COLORS[3], linewidth=1.0, marker=".", markersize=2, label="p99")
        ax2.set_yscale("log")
        if target_ms:
            ax2.axhline(target_ms, color="gray", linestyle="--", linewidth=0.9, label=f"SLO {target_ms:g} ms")
        ax.set_xlabel("时间（s）")
        ax.set_ylabel("批量（条）")
        ax2.set_ylabel("p99（ms，对数）")
        ax.set_title(f"{run.group} r{run.rep}", fontsize=9)
        lines1, labels1 = ax.get_legend_handles_labels()
        lines2, labels2 = ax2.get_legend_handles_labels()
        ax.legend(lines1 + lines2, labels1 + labels2, fontsize=6.5, loc="upper right", framealpha=0.85)
        ax.grid(alpha=0.2, linestyle="--")
    for idx in range(n, rows * cols):
        axes[idx // cols][idx % cols].axis("off")
    fig.suptitle("A 类：自适应批量与 p99 时间线（双轴）", fontsize=12)
    fig.tight_layout(rect=[0, 0.02, 1, 0.95])
    _fig_save(plt, fig, path, dpi)
    return True


def c_wal_timeline_chart(plt: Any, path: Path, groups: Sequence[Group], dpi: int) -> bool:
    controller_runs: List[Run] = []
    wal_runs: List[Run] = []
    for group in groups:
        for run in sorted(group.runs, key=lambda r: (r.rep, r.rel)):
            if not run.series.get("wal_mb"):
                continue
            wal_runs.append(run)
            if isinstance(run.series.get("controller_events"), list):
                controller_runs.append(run)
    runs = controller_runs if controller_runs else wal_runs
    if not runs:
        return False
    runs = runs[:MAX_TIMELINE_SUBPLOTS]
    n = len(runs)
    cols = min(3, n)
    rows = math.ceil(n / cols)
    interval = 0.2
    fig, axes = plt.subplots(rows, cols, figsize=(4.5 * cols, 3.2 * rows + 0.4), squeeze=False)
    for idx, run in enumerate(runs):
        ax = axes[idx // cols][idx % cols]
        interval = float(run.series.get("wal_interval_sec") or 0.2)
        wal = [float("nan") if v is None else float(v) for v in run.series["wal_mb"]]
        times = np.arange(len(wal)) * interval
        ax.plot(times, wal, color=COLORS[0], linewidth=1.2, label="WAL 大小")
        events = run.series.get("controller_events") or []
        for event_idx, event in enumerate(events):
            event_t = _num(event.get("t_ms"))
            if event_t is None:
                continue
            event_t_s = event_t / 1000.0
            ax.axvline(
                event_t_s,
                color=COLORS[3],
                linestyle="--",
                linewidth=0.9,
                label="快照触发" if event_idx == 0 else None,
            )
            sample_idx = int(round(event_t_s / interval))
            if 0 <= sample_idx < len(wal) and math.isfinite(wal[sample_idx]):
                ax.scatter([event_t_s], [wal[sample_idx]], color=COLORS[3], s=18, zorder=5)
                ax.annotate(
                    f"#{event_idx + 1}",
                    (event_t_s, wal[sample_idx]),
                    textcoords="offset points",
                    xytext=(4, 6) if event_idx % 2 == 0 else (4, -11),
                    fontsize=7,
                    color=COLORS[3],
                )
        ax.set_xlabel("时间（s，WAL 采样间隔 0.2 s）")
        ax.set_ylabel("WAL 大小（MB）")
        title = f"{run.group} r{run.rep}"
        if events:
            title += f"（红虚线/红点 = 快照触发，共 {len(events)} 次）"
        else:
            title += "（无 controller 事件数据）"
        ax.set_title(title, fontsize=9)
        ax.grid(alpha=0.2, linestyle="--")
        ax.margins(y=0.1)
    for idx in range(n, rows * cols):
        axes[idx // cols][idx % cols].axis("off")
    fig.suptitle("C 类：动态策略 WAL 时序与快照触发点", fontsize=12)
    fig.tight_layout(rect=[0, 0.02, 1, 0.95])
    _fig_save(plt, fig, path, dpi)
    return True


def b_qps_errors_chart(
    plt: Any, path: Path, groups: Sequence[Group], mode: str, control: str, dpi: int
) -> bool:
    qps_groups = [g for g in groups if g.metrics.get("throughput")]
    if not qps_groups:
        return False
    fig, axes = plt.subplots(1, 2, figsize=(12.0, 4.5))

    ax = axes[0]
    labels = [g.name for g in qps_groups]
    descs = [g.metrics["throughput"] for g in qps_groups]
    medians = [float(d["median"]) for d in descs]
    lows = [float(d["ci95"][0]) for d in descs]
    highs = [float(d["ci95"][1]) for d in descs]
    xs = np.arange(len(qps_groups))
    colors = [COLORS[1] if g.name == control else COLORS[0] for g in qps_groups]
    ax.bar(xs, medians, color=colors, edgecolor="black", linewidth=0.6, width=0.62)
    ax.errorbar(
        xs, medians,
        yerr=[np.array(medians) - np.array(lows), np.array(highs) - np.array(medians)],
        fmt="none", ecolor="#333333", capsize=4, elinewidth=1.0,
    )
    _annotate_values(ax, xs, highs, [fmt_num(v, 0) for v in medians])
    _set_group_ticks(ax, labels)
    ax.set_ylabel("QPS（中位数）")
    ax.set_title("读 QPS（误差棒 = 95% CI）", fontsize=11)
    ax.margins(y=0.18)
    _style_axes(ax)

    ax = axes[1]
    error_groups = [g for g in groups if g.metrics.get("error_rate_pct")]
    if error_groups:
        labels = [g.name for g in error_groups]
        descs = [g.metrics["error_rate_pct"] for g in error_groups]
        medians = [float(d["median"]) for d in descs]
        lows = [float(d["ci95"][0]) for d in descs]
        highs = [float(d["ci95"][1]) for d in descs]
        xs = np.arange(len(error_groups))
        colors = [COLORS[1] if g.name == control else COLORS[3] for g in error_groups]
        ax.bar(xs, medians, color=colors, edgecolor="black", linewidth=0.6, width=0.62)
        ax.errorbar(
            xs, medians,
            yerr=[np.array(medians) - np.array(lows), np.array(highs) - np.array(medians)],
            fmt="none", ecolor="#333333", capsize=4, elinewidth=1.0,
        )
        _annotate_values(ax, xs, highs, [fmt_pct(v) for v in medians])
        _set_group_ticks(ax, labels)
        ax.set_ylabel("错误率（%）")
        ax.set_title("错误率（含故障注入场景）", fontsize=11)
        ax.margins(y=0.2)
        _style_axes(ax)
    else:
        ax.text(0.5, 0.5, "所有组错误率为 0 或无数据", ha="center", va="center", fontsize=11)
        ax.axis("off")

    fig.suptitle("B 类：QPS 与错误率对比", fontsize=12)
    _fig_footnote(plt, fig, qps_groups)
    fig.tight_layout(rect=[0, 0.03, 1, 0.94])
    _fig_save(plt, fig, path, dpi)
    return True


def b_router_stats_chart(plt: Any, path: Path, groups: Sequence[Group], dpi: int) -> bool:
    runs: List[Run] = []
    for group in groups:
        for run in sorted(group.runs, key=lambda r: (r.rep, r.rel)):
            stats = run.series.get("router_stats")
            if stats and stats.get("replicas"):
                runs.append(run)
    if not runs:
        return False
    max_replicas = max(len(r.series["router_stats"]["replicas"]) for r in runs)
    if max_replicas == 0:
        return False
    labels = [f"{r.group} r{r.rep}" for r in runs]
    xs = np.arange(len(runs))
    width = 0.8 / max_replicas
    fig, ax = plt.subplots(figsize=(max(7.5, 1.3 * len(runs) + 4.0), 4.5))
    for replica_idx in range(max_replicas):
        heights = []
        for run in runs:
            replicas = run.series["router_stats"]["replicas"]
            hits = replicas[replica_idx].get("hits") if replica_idx < len(replicas) else None
            heights.append(float(hits) if hits is not None else 0.0)
        offsets = xs + (replica_idx - (max_replicas - 1) / 2.0) * width
        ax.bar(offsets, heights, width=width, label=f"副本 {replica_idx + 1}", color=COLORS[replica_idx % len(COLORS)], edgecolor="black", linewidth=0.4)
        _annotate_values(ax, offsets, heights, [fmt_num(v, 0) for v in heights], fontsize=7)
    _set_group_ticks(ax, labels)
    ax.set_ylabel("命中请求数")
    ax.set_title("B 类：路由器副本命中分布（router-stats.json）", fontsize=12)
    ax.legend(fontsize=8)
    ax.margins(y=0.18)
    _style_axes(ax)
    fig.tight_layout()
    _fig_save(plt, fig, path, dpi)
    return True


def generate_charts(
    mode: str,
    groups: Sequence[Group],
    control: str,
    target_ms: float,
    outdir: Path,
    dpi: int,
    issues: List[str],
) -> List[Dict[str, str]]:
    matplotlib_modules = load_matplotlib()
    if matplotlib_modules is None:
        issues.append(f"matplotlib 不可用，未生成图表：{_MPL_ERROR}")
        return []
    plt = matplotlib_modules["plt"]
    charts_dir = outdir / "charts"
    charts_dir.mkdir(parents=True, exist_ok=True)
    produced: List[Dict[str, str]] = []

    def run_chart(filename: str, caption: str, func: Any) -> None:
        path = charts_dir / filename
        try:
            ok = func(path)
        except Exception as exc:
            issues.append(f"图表 {filename} 生成失败：{type(exc).__name__}: {exc}")
            return
        if ok:
            produced.append({"file": f"charts/{filename}", "caption": caption})

    def bar(metric: str, filename: str, caption: str, title: str, ylabel: str) -> None:
        run_chart(
            filename,
            caption,
            lambda p: bar_ci_chart(plt, p, groups, metric, mode, control, title, ylabel, dpi),
        )

    if mode == "a":
        bar("throughput", "a_01_throughput_ci.png",
            "各配置吞吐中位数（误差棒 = bootstrap 95% CI）",
            "A 类：各配置写吞吐（中位数 ± 95% CI）", "吞吐（stmt/s，中位数）")
        run_chart("a_02_latency_quantiles.png", "p50 / p99 / p99.9 延迟对比（对数纵轴）",
                  lambda p: latency_quantile_chart(plt, p, groups, mode, dpi, "A 类：延迟分位对比"))
        if any("violation_rate_pct" in g.metrics for g in groups):
            bar("violation_rate_pct", "a_03_violation_rate.png",
                f"SLO 违规率对比（阈值 {target_ms:g} ms，误差棒 = 95% CI）",
                f"A 类：SLO（p99={target_ms:g} ms）违规率", "违规率（%）")
        run_chart("a_04_adaptive_timeline.png", "自适应批量与 p99 时间线（双轴，含 SLO 参考线）",
                  lambda p: adaptive_timeline_chart(plt, p, groups, target_ms, dpi))
    elif mode == "b":
        run_chart("b_01_qps_errors.png", "QPS 与错误率对比（左：QPS；右：错误率）",
                  lambda p: b_qps_errors_chart(plt, p, groups, mode, control, dpi))
        run_chart("b_02_leader_cpu.png", "Leader 节点 CPU 使用率（pidstat Average %CPU）",
                  lambda p: bar_ci_chart(plt, p, groups, "leader_cpu_pct", mode, control,
                                         "B 类：Leader CPU 使用率", "Leader CPU（%，pidstat Average）", dpi))
        run_chart("b_03_latency_quantiles.png", "读延迟分位对比（对数纵轴）",
                  lambda p: latency_quantile_chart(plt, p, groups, mode, dpi, "B 类：读延迟分位对比"))
        run_chart("b_04_router_stats.png", "路由器副本命中分布",
                  lambda p: b_router_stats_chart(plt, p, groups, dpi))
    else:
        bar("p99_us", "c_01_p99_ci.png", "各策略 p99 延迟中位数（95% CI）",
            "C 类：写 p99 延迟（中位数 ± 95% CI）", "p99（ms）")
        bar("throughput", "c_02_throughput.png", "各策略写吞吐中位数（95% CI）",
            "C 类：写吞吐（中位数 ± 95% CI）", "吞吐（stmt/s，中位数）")
        bar("wal_peak_mb", "c_03_wal_peak.png", "WAL 峰值（95% CI）",
            "C 类：WAL 峰值（中位数 ± 95% CI）", "WAL 峰值（MB）")
        bar("snapshots", "c_04_snapshots.png", "快照次数（文件系统新增快照目录）",
            "C 类：快照次数", "快照次数（次）")
        bar("rto_ms", "c_05_rto.png", "只读副本重启 RTO（95% CI）",
            "C 类：RTO（中位数 ± 95% CI）", "RTO（ms）")
        run_chart("c_06_latency_quantiles.png", "延迟分位对比（对数纵轴）",
                  lambda p: latency_quantile_chart(plt, p, groups, mode, dpi, "C 类：延迟分位对比"))
        run_chart("c_07_wal_timeline.png",
                  "动态策略 WAL 时序与快照触发点（#N 为 controller 事件；时间/原因/耗时见 stats.json）",
                  lambda p: c_wal_timeline_chart(plt, p, groups, dpi))

    issues_note = [] if produced else ["没有生成任何图表（数据缺少所需指标或 matplotlib 不可用）。"]
    issues.extend(issues_note)
    return produced


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------
def resolve_target(
    refs: Sequence[RunRef], root: Path, cli_ms: Optional[float], issues: List[str]
) -> Tuple[float, str]:
    if cli_ms is not None:
        if cli_ms <= 0:
            raise DataError("--target-p99-ms 必须为正数。")
        return float(cli_ms) * 1000.0, "命令行 --target-p99-ms"
    for ref in refs:
        summary_path = ref.path / "summary.json"
        if not summary_path.is_file():
            continue
        try:
            data = load_json(summary_path)
        except DataError:
            continue
        if not isinstance(data, dict):
            continue
        target = _num(data.get("target_p99_us"))
        if target is not None and target > 0:
            return target, f"自适应 summary 的 target_p99_us（{_rel(summary_path, root)}）"
    issues.append("说明：数据中未找到 target_p99_us，违规率阈值使用缺省 80 ms（可用 --target-p99-ms 覆盖）。")
    return 80000.0, "缺省 80 ms（数据中未找到 target_p99_us）"


def detect_mode(runs: Sequence[Run], requested: str, issues: List[str]) -> str:
    layouts = {run.layout for run in runs}
    reads = sum(1 for run in runs if run.is_read)
    if "parts" in layouts:
        detected = "c"
    elif reads > len(runs) / 2.0:
        detected = "b"
    else:
        detected = "a"
    if "parts" in layouts and "summary" in layouts:
        issues.append("提示：同一结果目录中同时存在 C 类分段布局和 A/B 类 summary 布局，按 C 类处理。")
    if requested and requested != "auto":
        if requested != detected:
            issues.append(f"提示：--mode {requested} 与自动识别的模式 {detected} 不一致，按 --mode 处理。")
        return requested
    return detected


def dedupe_reps(groups: Sequence[Group], issues: List[str]) -> None:
    for group in groups:
        used = set()
        for run in sorted(group.runs, key=lambda r: (r.rep, r.rel)):
            new_rep = run.rep
            while new_rep in used:
                new_rep += 1
            if new_rep != run.rep:
                issues.append(
                    f"[{group.name}] 重复号 r{run.rep} 重复，已将 {run.rel} 记为 r{new_rep}"
                )
            run.rep = new_rep
            used.add(new_rep)


def build_stats(
    args: argparse.Namespace,
    root: Path,
    outdir: Path,
    mode: str,
    groups: Sequence[Group],
    comparisons: Dict[str, Dict[str, Any]],
    control: str,
    target_us: float,
    target_source: str,
    missing: Sequence[Dict[str, Any]],
    issues: Sequence[str],
    charts: Sequence[Dict[str, str]],
    resamples: int,
    seed: int,
) -> Dict[str, Any]:
    return to_builtin({
        "tool": PROG,
        "version": VERSION,
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "command": " ".join(sys.argv),
        "results_dir": str(root),
        "outdir": str(outdir),
        "mode": mode,
        "mode_requested": args.mode,
        "control": control,
        "target_p99_us": target_us,
        "target_p99_ms": target_us / 1000.0,
        "target_source": target_source,
        "reps_expected": args.reps,
        "bootstrap": {
            "statistic": "median",
            "resamples": resamples,
            "seed": seed,
            "ci": "95% percentile",
        },
        "mann_whitney": {
            "test": "two-sided Mann-Whitney U",
            "p_method": "normal approximation with tie correction and continuity correction",
            "effect_size": "r = Z / sqrt(n1+n2)",
            "exact_permutation_max_combos": EXACT_MAX_COMBOS,
        },
        "group_order": [g.name for g in groups],
        "groups": {g.name: g.to_dict() for g in groups},
        "comparisons": comparisons,
        "missing_repeats": list(missing),
        "issues": list(issues),
        "charts": list(charts),
    })


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    epilog = """\
目录约定
--------
运行目录（实验根目录下任意深度，最多 5 层）满足以下任一条件：
  * 含 summary.json                      -> A/B 类单次运行
  * 含 part-c*.csv / part-c*.json        -> C 类 4 段运行
组名与重复号由相对路径推导：
  <组>/<数据集>/r<重复号>/... 或 <组名>-r<重复号>/...
去掉末尾的 -rN / rN / runN / repN / 纯数字后缀，剩余路径即组名。

示例
----
  python scripts/w4_analyze.py --results results/W4/A --mode a \\
      --groups static-b8,static-b32,static-b64,adaptive --reps 5 \\
      --outdir results/W4/A/analysis
  python scripts/w4_analyze.py --results results/W4/B --mode b --reps 5
  python scripts/w4_analyze.py --results results/W4/C --mode c --reps 5 \\
      --control default

输出
----
  <outdir>/tables.md、<outdir>/stats.json、<outdir>/charts/*.png
"""
    parser = argparse.ArgumentParser(
        prog=PROG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description=(
            "rqlite 课程大作业 W4 正式实验统计分析工具：\n"
            "读取 A/B/C 三类原始数据（summary.json、lat.csv、part-c*.csv、\n"
            "wal_bytes.txt、snapshots.txt、rto_ms.txt、controller.json、\n"
            "pidstat-leader.txt 等），输出 Markdown 表格、stats.json 与中文图表。\n"
            "纯 Python + numpy + matplotlib，不依赖 scipy / pandas。"
        ),
        epilog=epilog,
    )
    parser.add_argument(
        "--results", required=True, metavar="DIR",
        help="实验根目录，例如 results/W4/A（必填）",
    )
    parser.add_argument(
        "--mode", choices=["auto", "a", "b", "c"], default="auto",
        help="实验类型：a=写入/自适应批量，b=读取/路由，c=快照调度（默认 auto 自动识别）",
    )
    parser.add_argument(
        "--groups", default=None, metavar="A,B,...",
        help="逗号分隔的分组名或 glob（如 static-b8,static-b32,adaptive）；缺省自动发现全部子目录",
    )
    parser.add_argument(
        "--outdir", default=None, metavar="DIR",
        help="输出目录（默认 <results>/analysis）",
    )
    parser.add_argument(
        "--control", default=None, metavar="GROUP",
        help="对照组组名（默认：A=static-b8，B=leader，C=default）",
    )
    parser.add_argument(
        "--target-p99-ms", type=float, default=None, metavar="MS",
        help="SLO 阈值（毫秒），用于违规率；缺省从 adaptive summary 的 target_p99_us 读取，否则 80",
    )
    parser.add_argument(
        "--reps", type=int, default=None, metavar="N",
        help="每组期望重复次数，用于缺失重复提示（如 W4 的 5）",
    )
    parser.add_argument(
        "--bootstrap", type=int, default=BOOTSTRAP_RESAMPLES, metavar="N",
        help=f"bootstrap 重采样次数（默认 {BOOTSTRAP_RESAMPLES}）",
    )
    parser.add_argument(
        "--seed", type=int, default=BOOTSTRAP_SEED, metavar="N",
        help=f"bootstrap 随机种子（默认 {BOOTSTRAP_SEED}）",
    )
    parser.add_argument(
        "--dpi", type=int, default=DEFAULT_DPI, metavar="N",
        help=f"图表输出 DPI（默认 {DEFAULT_DPI}）",
    )
    parser.add_argument(
        "--no-charts", action="store_true",
        help="只生成 tables.md 与 stats.json，不生成图表",
    )
    parser.add_argument(
        "--verbose", action="store_true",
        help="输出更多进度与全部提示信息",
    )
    return parser.parse_args(argv)


def run_analysis(args: argparse.Namespace) -> int:
    root = Path(args.results).expanduser().resolve()
    if not root.is_dir():
        raise DataError(f"实验根目录不存在或不是目录：{root}")
    if args.reps is not None and args.reps <= 0:
        raise DataError("--reps 必须为正整数。")
    if args.bootstrap <= 0:
        raise DataError("--bootstrap 必须为正整数。")
    if args.dpi <= 0:
        raise DataError("--dpi 必须为正整数。")
    outdir = Path(args.outdir).expanduser().resolve() if args.outdir else root / "analysis"
    outdir.mkdir(parents=True, exist_ok=True)

    resamples = int(args.bootstrap)
    seed = int(args.seed)
    issues: List[str] = []

    if PYDEPS_DIR:
        print(f"[{PROG}] matplotlib 依赖路径：{PYDEPS_DIR}")

    refs = discover_run_dirs(root)
    all_group_names: List[str] = []
    for ref in refs:
        if ref.group not in all_group_names:
            all_group_names.append(ref.group)
    print(f"[{PROG}] 发现 {len(refs)} 次运行、{len(all_group_names)} 个候选分组：{', '.join(all_group_names)}")

    specs = [s.strip() for s in args.groups.split(",") if s.strip()] if args.groups else []
    selected_names = select_group_names(all_group_names, specs, issues)
    selected_set = set(selected_names)
    selected_refs = [ref for ref in refs if ref.group in selected_set]

    target_us, target_source = resolve_target(selected_refs, root, args.target_p99_ms, issues)

    runs = parse_runs(selected_refs, root, target_us, issues)
    if not runs:
        raise DataError("所有运行目录解析失败，无法生成报告。请检查数据文件是否完整。")
    parsed_groups: Dict[str, Group] = {}
    for run in runs:
        parsed_groups.setdefault(run.group, Group(name=run.group, runs=[])).runs.append(run)
    groups: List[Group] = [parsed_groups[name] for name in selected_names if name in parsed_groups]
    dedupe_reps(groups, issues)
    for group in groups:
        group.runs.sort(key=lambda r: (r.rep, r.rel))

    mode = detect_mode(runs, args.mode, issues)
    if mode == "b":
        # B 类为读延迟，不使用 SLO 违规率，去掉“未找到 target_p99_us”的噪音提示
        issues[:] = [
            item for item in issues
            if not item.startswith("说明：数据中未找到 target_p99_us")
        ]
    groups = [Group(name=g.name, runs=g.runs) for g in groups]
    groups = [
        parsed_groups[name] for name in order_group_names(
            [g.name for g in groups], mode, given_order=selected_names if specs else None
        ) if name in parsed_groups
    ]

    control = resolve_control(args.control, [g.name for g in groups], mode, issues)
    summarize_groups(groups, resamples, seed)
    missing = detect_missing_repeats(groups, args.reps)
    if missing and args.reps:
        issues.append(
            f"说明：--reps {args.reps} 为期望重复次数；W3 验证数据每组仅 1–2 次，"
            f"正式实验（W4）需补齐到 ≥{args.reps} 次。"
        )
    comparisons = build_comparisons(groups, control, mode)

    charts: List[Dict[str, str]] = []
    if not args.no_charts:
        charts = generate_charts(mode, groups, control, target_us / 1000.0, outdir, int(args.dpi), issues)
    else:
        print(f"[{PROG}] 已按 --no-charts 跳过图表生成")

    stats = build_stats(
        args, root, outdir, mode, groups, comparisons, control,
        target_us, target_source, missing, issues, charts, resamples, seed,
    )
    stats_path = outdir / "stats.json"
    stats_path.write_text(json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")

    generated_at = stats["generated_at"]
    meta = {
        "results_dir": str(root),
        "outdir": str(outdir),
        "mode": mode,
        "target_ms": target_us / 1000.0,
        "target_source": target_source,
        "control": control,
        "resamples": resamples,
        "seed": seed,
        "generated_at": generated_at,
    }
    tables_path = outdir / "tables.md"
    write_tables_md(tables_path, meta, groups, comparisons, missing, issues, charts)

    # 控制台摘要
    print()
    print(f"[{PROG}] 模式={mode}（{MODE_LABEL[mode]}）  对照={control}  SLO={target_us / 1000.0:g} ms")
    print(f"[{PROG}] 分组汇总（中位数）：")
    for group in groups:
        throughput = group.metrics.get("throughput")
        p99 = group.metrics.get("p99_us")
        through_str = fmt_num(throughput["median"], 0) if throughput else "—"
        p99_str = fmt_num(p99["median"] / 1000.0, 2) if p99 else "—"
        unit = "QPS" if mode == "b" else "stmt/s"
        line = f"    {group.name:<26} n={len(group.runs)}  吞吐={through_str} {unit}  p99={p99_str} ms"
        if group.name != control:
            comp = comparisons.get(group.name, {}).get("metrics", {}).get(PRIMARY_METRIC[mode])
            if comp and comp.get("p") is not None:
                line += f"  p(主指标)={fmt_p(comp['p'])}"
        print(line)
    print()
    print(f"[{PROG}] 已写出：")
    print(f"    {tables_path}")
    print(f"    {stats_path}")
    if charts:
        print(f"    {outdir / 'charts'}（{len(charts)} 张图）")
    if issues:
        print()
        print(f"[{PROG}] 共 {len(issues)} 条数据/配置提示：")
        limit = len(issues) if args.verbose else min(12, len(issues))
        for item in issues[:limit]:
            print(f"    - {item}")
        if limit < len(issues):
            print(f"    ...（其余 {len(issues) - limit} 条见 tables.md / stats.json）")
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
    args = parse_args(argv)
    try:
        return run_analysis(args)
    except DataError as exc:
        print(f"错误：{exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("已中断。", file=sys.stderr)
        return 130
    except Exception as exc:  # pragma: no cover - 兜底，给出可读错误
        import traceback
        traceback.print_exc()
        print(f"错误：分析失败（{type(exc).__name__}: {exc}）。", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())


