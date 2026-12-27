"""Generate the A-route figures from archived experiment records."""
import argparse
import csv
import json
from pathlib import Path
import statistics as st

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib import font_manager
import numpy as np

BASE = Path(__file__).resolve().parents[1]
RESULTS = BASE/'结果'
OUT = BASE/'定稿图表'
OUT.mkdir(exist_ok=True)
for path in [Path('C:/Windows/Fonts/msyh.ttc'), Path('/mnt/c/Windows/Fonts/msyh.ttc')]:
    if path.exists():
        font_manager.fontManager.addfont(path)
        plt.rcParams['font.family'] = font_manager.FontProperties(fname=path).get_name()
        break
plt.rcParams.update({'axes.unicode_minus': False, 'axes.spines.top': False,
                     'axes.spines.right': False, 'pdf.fonttype': 42, 'font.size': 10})
BLUE, GREEN, GRAY, ORANGE = '#3677a9', '#14826d', '#778696', '#b37639'


def read_rows(directory, name='逐轮.csv'):
    with (directory/name).open(encoding='utf-8-sig') as f:
        return list(csv.DictReader(f))


def median(rows, field):
    return st.median(float(r[field]) for r in rows)


def save(fig, filename, title, note):
    fig.suptitle(title, x=.06, y=.98, ha='left', fontsize=17, weight='bold')
    fig.text(.06, .025, note, fontsize=9, color='#425466', va='bottom')
    fig.tight_layout(rect=(.035, .075, .985, .925), h_pad=2.4)
    for ext in ('png', 'pdf'):
        fig.savefig(OUT/f'{filename}.{ext}', dpi=220, facecolor='white')
    plt.close(fig)


def panel(ax, title, labels, vals, colors, digits=0, samples=None, scale='linear'):
    ax.set_title(title, loc='left', weight='bold', pad=10)
    ax.bar(np.arange(len(vals)), vals, color=colors, width=.59, alpha=.87)
    ax.set_xticks(np.arange(len(vals)), labels)
    ax.set_yscale(scale)
    ax.set_axisbelow(True)
    ax.grid(axis='y', alpha=.2)
    high = max(vals)
    for i, val in enumerate(vals):
        top = val
        if samples is not None:
            points = samples[i]
            ax.scatter(i+np.linspace(-.14,.14,len(points)), points, s=18, color='#243343', zorder=3)
            high = max(high, max(points))
            top = max(top, max(points))
        ax.annotate(f'{val:,.{digits}f}', (i, top), xytext=(0, 4), textcoords='offset points',
                    ha='center', fontsize=9)
    if scale == 'log':
        low = min(vals)
        if samples is not None:
            low = min(low, *(min(v) for v in samples))
        ax.set_ylim(low*.65, high*1.85)
    else:
        ax.set_ylim(0, high*1.24)


def comparison(ax, rows, field, title, keys, labels, digits=0, scale='linear'):
    samples = [[float(r[field]) for r in rows if r['strategy']==k] for k in keys]
    if not samples[0] or len(samples[0]) != len(samples[1]):
        raise ValueError('Each strategy must have the same nonzero sample count')
    panel(ax, title, labels, list(map(st.median,samples)), [BLUE,GREEN],
          digits=digits, samples=samples, scale=scale)


def baseline(source):
    names = ['static-b8','static-b32','static-b64','tx-b64','queued-b1']
    rows = {}
    for name in names:
        runs = []
        for rep in range(1, 6):
            directory = source/f'{name}-r{rep}'
            summary = json.loads((directory/'summary.json').read_text(encoding='utf-8'))
            env = json.loads((directory/'env.json').read_text(encoding='utf-8'))
            with (directory/'lat.csv').open(encoding='utf-8-sig') as f:
                latency_us = [float(row['latency_us']) for row in csv.DictReader(f)]
            runs.append([summary['statements_per_sec'],
                         np.quantile(latency_us, .99)/1000,
                         env['wal_growth_mb']])
        rows[name] = np.median(runs, axis=0)
    labels = ['固定 8','固定 32','固定 64','事务 64','队列 1†']
    fig, ax = plt.subplots(1,3,figsize=(13,4.5))
    for i, (title,digits,scale) in enumerate([('工具报告吞吐（条/秒）',0,'linear'),
            ('批次 p99（ms，对数轴）',1,'log'),('Leader WAL 净增长（MB）',0,'linear')]):
        panel(ax[i],title,labels,[rows[k][i] for k in names],[GRAY]*3+[GREEN,ORANGE],digits,scale=scale)
    save(fig,'01_本机五组基线','本机混合读写：原生 rqlite 五组写入基线',
         f'数据：{source.name}。每组 5 次，柱为中位数。† 队列 1 统计异步入队确认，和同步写入的确认语义不同。')


def transaction(directory):
    rows=read_rows(directory)
    fig,axes=plt.subplots(2,2,figsize=(9.8,6.8))
    fields=[('steady_e2e_p99_ms','稳态写入端到端 p99（ms，对数轴）',0,'log'),
            ('wal_net_bytes_per_sql','Leader WAL 净增长（字节/SQL）',0,'linear'),
            ('throughput_including_drain','写入吞吐（条/秒，含排空）',0,'linear'),
            ('steady_over_100ms_pct','端到端超过 100 ms 的比例（%）',2,'linear')]
    for ax,(field,title,digits,scale) in zip(axes.flat,fields):
        comparison(ax,rows,field,title,('tx_off','tx_on'),('事务关闭','事务开启'),digits,scale)
    save(fig,'02_新版事务消融','新版 A：事务开关消融',
         f'{len(rows)//2} 对运行，柱为中位数，点为单次运行。两组均启用新版自适应，计划写入 {float(rows[0]["offered_sql_s"]):,.0f} 条/秒。数据：{directory.name}')


def adaptive(dynamic_source, mixed_source):
    log={}
    for typ,source in [('动态写入',dynamic_source),('混合读写',mixed_source)]:
        rows = read_rows(source)
        phases = read_rows(source, '分阶段.csv')
        fixed = [row for row in rows if row['strategy'] == 'fixed128']
        new = [row for row in rows if row['strategy'] == 'feedback_flush']
        if not fixed or {row['rep'] for row in fixed} != {row['rep'] for row in new}:
            raise ValueError(f'Missing paired adaptive runs in {source}')
        improvement = 100 * (1 - median(new,'e2e_p99_ms') / median(fixed,'e2e_p99_ms'))
        log[typ] = {'source': source.name, 'pairs': len(fixed),
                    'relative_e2e_p99_reduction_pct': improvement}
        keys=('fixed128','feedback_flush')
        labels=('固定事务 128','新版自适应')
        fig,axes=plt.subplots(2,2,figsize=(11,7.7))
        comparison(axes[0,0],rows,'e2e_p99_ms','整体写入端到端 p99（ms）',keys,labels)
        comparison(axes[0,1],rows,'end_to_end_over_100ms_pct','端到端超过 100 ms 的比例（%）',keys,labels,1)
        comparison(axes[1,0],rows,'stmt_s','写入吞吐（条/秒，含排空）',keys,labels)
        ax=axes[1,1]
        if typ=='动态写入':
            order=('low1','medium','high1','preburst','burst','postburst','low2','high2')
            ticks=('低速①','中速','高速①','突发前','突发','突发后','低速②','高速②')
        else:
            order=('before_reads','with_reads','after_reads')
            ticks=('读干扰前','读干扰中','读干扰后')
        for s,l,c in zip(keys,labels,(BLUE,GREEN)):
            values=[median([r for r in phases if r['phase']==phase and r['strategy']==s],'e2e_p99_ms') for phase in order]
            ax.plot(ticks,values,marker='o',label=l,color=c)
        ax.set_title('各阶段写入端到端 p99（ms，对数轴）',loc='left',weight='bold')
        ax.set_yscale('log')
        ax.grid(axis='y',alpha=.2)
        ax.legend(frameon=False,fontsize=9)
        ax.tick_params(axis='x',labelrotation=25 if typ=='动态写入' else 0,labelsize=9)
        filename='03_动态写入' if typ=='动态写入' else '04_混合读写'
        save(fig,filename,f'{typ}：新版自适应相对固定事务 128',
             f'本批每组 {len(rows)//2} 次，柱为中位数，点为单次运行。数据：{source.name}')
    (OUT/'图表数据来源.json').write_text(json.dumps(log,ensure_ascii=False,indent=2),encoding='utf-8')
    print(json.dumps(log,ensure_ascii=False,indent=2))


if __name__=='__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--baseline-only', action='store_true', help='only generate the five baseline figures')
    parser.add_argument('--baseline-results', type=Path, default=BASE.parent/'分析')
    parser.add_argument('--tx-results', type=Path, default=RESULTS/'新版事务消融'/'20261216-225802-775016')
    parser.add_argument('--dynamic-results', type=Path, default=RESULTS/'反馈优化动态'/'20261216-191007-825491')
    parser.add_argument('--mixed-results', type=Path, default=RESULTS/'反馈优化混合读写'/'20261216-215504-321865')
    parser.add_argument('--outdir', type=Path, default=OUT)
    args = parser.parse_args()
    OUT = args.outdir
    OUT.mkdir(parents=True, exist_ok=True)
    baseline(args.baseline_results)
    if not args.baseline_only:
        transaction(args.tx_results)
        adaptive(args.dynamic_results, args.mixed_results)
