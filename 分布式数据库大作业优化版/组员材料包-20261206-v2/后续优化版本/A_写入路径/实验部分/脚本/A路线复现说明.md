# A 路线定稿复现

从本文件所在的 `实验部分/脚本/` 目录打开 PowerShell，按需要执行：

```powershell
wsl -d Ubuntu-24.04 --exec python3 -u ./run_native_baselines.py --reps 5
wsl -d Ubuntu-24.04 --exec python3 -u ./run_feedback_tx_ablation.py --reps 5 --write-rate 5000
wsl -d Ubuntu-24.04 --exec python3 -u ./run_feedback_dynamic.py --reps 5
wsl -d Ubuntu-24.04 --exec python3 -u ./run_feedback_mixed.py --reps 5 --write-rate 50000
```

前五组脚本使用本机归档的闭环混合读写配置。写入 30 秒、8 并发、2 秒预热，在写入进程启动约第 10 秒叠加 12 秒、8 并发 weak 读取，读预热 1 秒。前三组固定批量 8/32/64，第四组固定事务 64，第五组原生单条异步队列。每配置 5 次，每次使用新集群，轮间轮换顺序。异步队列在跑完并记录 WAL 后通过额外的等待屏障核验数据库，屏障写入不计入性能结果。复跑用共同集群启动流程和轮换次序，运行清单和命令随结果归档。

脚本使用 Ubuntu 24.04 WSL 中的 Python、`/root/rqlite-course/bin/{rqlited,rqload}`、`/usr/local/go/bin/go`，以及挂载到 `/data` 的原实验盘 `rqlite-data`。新版三项实验从同级 A 路径的 `优化版本/代码/rqadapt_build.go` 构建。Python 绘图环境需要 NumPy 和 Matplotlib。

每次复跑输出到 `实验部分/结果/<实验名>/<时间戳>/`。终端最后一行显示路径，旧结果不被覆盖。定稿图默认仍由已选定的历史数据生成：

```powershell
python .\plot_final_a.py
```

例如，仅用新跑的前五组生成基线图，可以把路径换成刚才输出的目录：

```powershell
python .\plot_final_a.py --baseline-only --baseline-results '../结果/本机五组基线复跑/<时间戳>' --outdir '../复跑图表'
```

动态写入图默认读取 `反馈优化动态/20261216-191007-825491`，混合读写图默认读取 `反馈优化混合读写/20261216-215504-321865`。两批都是各策略 5 次，与图注和 `定稿图表/图表数据来源.json` 一致。要用新跑的四批数据同时出图，可在同一条命令上分别指定 `--baseline-results`、`--tx-results`、`--dynamic-results`、`--mixed-results`。基线合图按定稿协议读取每配置 5 次。指定 `--outdir` 可将新图和原定稿图分开。

定稿入口依赖 `run.py`、`run_feedback_dynamic.py`（混合入口和事务消融复用其公共代码）、`mixed_workload.patch` 和正式 Go 源码。`run.py` 供上述入口导入集群辅助函数，重跑定稿实验时执行前面列出的四条命令。

`实验部分/分析/`、`结果/正式/` 及根级 `provenance.json` 对应早期实验。其中的历史路径和统计口径保留用于追溯，定稿四张图由前面指定的结果目录生成。

`__pycache__` 是可再生成的缓存。`w4_analyze.py` 用于可选的原 W4 风格单项统计和图，建议保留。
