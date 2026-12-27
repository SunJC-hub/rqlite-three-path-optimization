from pathlib import Path
import json,shutil,subprocess,sys,hashlib
import numpy as np
import matplotlib
matplotlib.use('Agg')
from matplotlib import pyplot as plt,font_manager
sys.stdout.reconfigure(encoding='utf-8',errors='replace')
ROOT=Path(__file__).resolve().parent.parent
B=ROOT/'B_读取路径'
SOURCE=B/'优化版本/脚本/w4_analyze.py'
for f in [Path('C:/Windows/Fonts/msyh.ttc'),Path('/mnt/c/Windows/Fonts/msyh.ttc')]:
 if f.exists():font_manager.fontManager.addfont(str(f));plt.rcParams['font.sans-serif']=['Microsoft YaHei','DejaVu Sans'];break
plt.rcParams['axes.unicode_minus']=False
original=B/'原始版本/结果/正式'
common8=['leader','native-rr','native-rr-fault','native-rr-lag']
common32=['native-rr-base-c32','native-rr-lag-c32']
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def copy_run(src,dst):
 if not (src/'read.json').is_file():raise RuntimeError('Missing formal run: '+str(src))
 dst.mkdir(parents=True,exist_ok=True)
 for p in src.iterdir():
  if not p.is_file():continue
  q=dst/p.name
  if q.exists() and q.read_bytes()!=p.read_bytes():raise RuntimeError('Refusing conflicting result overwrite: '+str(q))
  if p.resolve()!=q.resolve() and not q.exists():shutil.copy2(p,q)
def supplemental(folder,groups,out,version,conc):
 records={g:[json.loads((folder/f'{g}-r{i}/read.json').read_text(encoding='utf-8')) for i in range(1,6)] for g in groups}
 for key,name,ylabel in [('max','b_05_max_latency.png','每轮最大延迟的中位数（ms，对数刻度）'),('success','b_06_success_qps.png','成功读吞吐（QPS，中位数）')]:
  vals=[];low=[];high=[];samples=[]
  for g in groups:
   xs=np.array([d['latency']['max_us']/1000 if key=='max' else d['statements_per_sec'] for d in records[g]],dtype=float)
   rng=np.random.default_rng(42);boots=np.median(rng.choice(xs,size=(10000,5),replace=True),axis=1)
   med=float(np.median(xs));ci=np.percentile(boots,[2.5,97.5]);vals.append(med);low.append(max(0,med-ci[0]));high.append(max(0,ci[1]-med));samples.append(xs)
  fig,ax=plt.subplots(figsize=(max(10,len(groups)*1.75),6.5))
  x=np.arange(len(groups));colors=['#2676b6' if 'router-' in g else '#e79637' if g.startswith('native') else '#778899' for g in groups]
  ax.bar(x,vals,color=colors,edgecolor='#333333',linewidth=.6,yerr=np.array([low,high]),capsize=4,error_kw={'elinewidth':1.3})
  for i,xs in enumerate(samples):ax.scatter(i+np.linspace(-.12,.12,5),xs,s=17,color='#333333',alpha=.55,zorder=4)
  if key=='max':
   ax.set_yscale('log');ax.set_ylim(min(np.min(v) for v in samples)*.55,max(np.max(v) for v in samples)*2.3)
  else:ax.set_ylim(0,max(v+h for v,h in zip(vals,high))*1.2)
  for i,v in enumerate(vals):ax.text(i,(v+high[i])*1.13 if key=='max' else v+high[i]+ax.get_ylim()[1]*.02,f'{v:,.1f}' if key=='max' else f'{v:,.0f}',ha='center',fontsize=10)
  ax.set_xticks(x,groups,rotation=18,ha='right');ax.set_ylabel(ylabel);ax.set_title(f'{version} · c={conc} · '+('最大请求延迟' if key=='max' else '成功吞吐')+'（每组5轮）')
  ax.grid(axis='y',alpha=.2);ax.set_axisbelow(True)
  note='误差棒：bootstrap中位数95% CI；散点：各轮观测。'
  if key=='max':note+='延迟包含失败尝试；快速失败不等于有效服务。'
  else:note+='使用原始statements_per_sec，避免将故障场景的快速失败计为成功吞吐。'
  fig.text(.02,.015,note,fontsize=9);fig.tight_layout(rect=[0,.055,1,1]);fig.savefig(out/'charts'/name,dpi=220);plt.close(fig)

all_manifests=[]
for version,tag in [('原始版本','orig'),('优化版本','opt')]:
 v=B/version;script=v/'脚本/w4_analyze.py';script.parent.mkdir(exist_ok=True);script.write_bytes(SOURCE.read_bytes())
 for conc,shared,own in [(8,common8,[f'router-{tag}',f'router-{tag}-fault',f'router-{tag}-lag']),(32,common32,[f'router-{tag}-base-c32',f'router-{tag}-lag-c32'])]:
  groups=shared+own
  folder=v/'结果'/('正式' if conc==8 else '正式_c32')
  out=v/'图表'/f'正式_c{conc}'
  out.mkdir(parents=True,exist_ok=True)
  inputs=[]
  for g in groups:
   for rep in range(1,6):
    src=(original if conc==8 else v/'结果/正式_c32')/f'{g}-r{rep}'
    if conc==8 and g in own:src=(v/'结果/正式')/f'{g}-r{rep}'
    dst=folder/f'{g}-r{rep}';copy_run(src,dst)
    d=json.loads((dst/'read.json').read_text(encoding='utf-8'))
    if d['concurrency']!=conc:raise RuntimeError('Concurrency mismatch: '+str(dst))
    if tag=='opt' and g in own:
     st=json.loads((dst/'router-stats.json').read_text(encoding='utf-8'))
     if st.get('proxy_fast') is not True or st.get('replica_timeout_ms')!=250:raise RuntimeError('Wrong final candidate flags')
    inputs.append({'group':g,'rep':rep,'source':str(src),'delivered':str(dst),'read_sha256':digest(dst/'read.json')})
  control='leader' if conc==8 else 'native-rr-base-c32'
  subprocess.run([sys.executable,str(script),'--results',str(folder),'--mode','b','--groups',','.join(groups),'--reps','5','--control',control,'--outdir',str(out)],check=True)
  supplemental(folder,groups,out,version,conc)
  manifest={'version':version,'concurrency':conc,'groups':groups,'runs':len(inputs),'control':control,'source_analysis_sha256':digest(script),'source_analysis_unchanged':digest(script)==digest(SOURCE),'shared_baselines':'共同基线按同一正式轮次复制，未重跑，未修改任何观测值。','inputs':inputs}
  (out/'数据来源.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2),encoding='utf-8');all_manifests.append(manifest)
  links=['# '+version+f'：正式结果图表 c={conc}','','只包含本版本代理和共同基线，不包含另一版代理；未使用短测或历史W4归档。','']
  for f in sorted((out/'charts').glob('*.png')):links.append(f'![{f.stem}](charts/{f.name})\n')
  links+=['详细统计见 [tables.md](tables.md)，原始来源与SHA256见 [数据来源.json](数据来源.json)。','QPS原图为尝试吞吐，特别是native-rr-fault包含约50%失败；b_06为成功吞吐。b_05补充每轮最大延迟中位数，不是把所有请求合并计算的最大值。','原分析绘图脚本保持原样，b_05/b_06为本次独立补充图。']
  (out/'图表说明.md').write_text('\n'.join(links),encoding='utf-8')
 (v/'最终图表索引.md').write_text(f'# {version}最终图表\n\n- [c=8 主实验](图表/正式_c8/图表说明.md)\n- [c=32 补充实验](图表/正式_c32/图表说明.md)\n\n每组使用最后正式实验5轮结果；共同基线复制归档，但原代理与优化代理从未放入同一张图。历史analysis与短测图不作为本次最终图表。\n',encoding='utf-8')
summary={'views':[dict(version=m['version'],concurrency=m['concurrency'],groups=m['groups'],runs=m['runs']) for m in all_manifests],'total_png':sum(len(list((B/m['version']/'图表'/f"正式_c{m['concurrency']}"/'charts').glob('*.png'))) for m in all_manifests)}
(ROOT/'环境核验').mkdir(parents=True,exist_ok=True)
(ROOT/'环境核验'/'B分版本绘图核验.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2),encoding='utf-8')
print(json.dumps(summary,ensure_ascii=False,indent=2))
