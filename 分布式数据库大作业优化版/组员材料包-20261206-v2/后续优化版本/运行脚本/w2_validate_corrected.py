from pathlib import Path
import re,json,sys,hashlib
root=Path(__file__).resolve().parent.parent
base=root/'W0-W2_本次重跑/结果/w2'
rows=[];errors=[]
def scalar(text,name,default=0):
 m=re.search(r'^@'+re.escape(name)+r':\s*(\d+)',text,re.M);return int(m.group(1)) if m else default
def hist_sum(text,name):
 active=False;total=0
 for line in text.splitlines():
  if line.startswith('@'):
   if active:break
   active=line.startswith('@'+name+':')
  elif active:
   m=re.match(r'^\s*\[.*?[\]\)]\s+(\d+)',line)
   if m:total+=int(m.group(1))
 return total
for category,labels in [('write-trace',['b1-c1','b8-c8','b64-c1','b64-c8','b64tx-c1','queue-b1-c1','queue-b64-c4']),('fdatasync',['b1-c1','b64-c1','b64-c8','b64tx-c1','queue-b1-c1','queue-b64-c4'])]:
 for label in labels:
  d=base/category/label
  raw=d/('bpftrace-fdatasync.txt' if category=='write-trace' else 'fdatasync.txt');t=raw.read_text(encoding='utf-8')
  m=re.search(r'leader_distro_pid=(\d+)',t)
  if not m:errors.append(str(raw)+': missing probe context');continue
  leader_pid=int(m.group(1));leader=scalar(t,'leader');completed=scalar(t,'completed');leader_completed=scalar(t,'leader_completed');total=scalar(t,'count')
  pernode={int(p):int(n) for p,n in re.findall(r'^@all\[(\d+)\]:\s*(\d+)',t,re.M)}
  if leader<=0 or pernode.get(leader_pid)!=leader:errors.append(str(raw)+': leader missing or disagrees with node map')
  if len(pernode)!=5 or sum(pernode.values())!=total:errors.append(str(raw)+': node/global mismatch')
  if hist_sum(t,'us')!=completed or hist_sum(t,'leader_us')!=leader_completed:errors.append(str(raw)+': histogram/completion mismatch')
  if completed>total or leader_completed>leader:errors.append(str(raw)+': completion count exceeds entries')
  phase='clean' if category=='write-trace' else 'load'
  wal=json.loads((d/f'wal-{phase}.json').read_text());a=json.loads((d/f'wal-{phase}-before.json').read_text());b=json.loads((d/f'wal-{phase}-after.json').read_text())
  count=b['smoke_rows']-a['smoke_rows']
  if count<=0 or count!=wal['committed_statements']:errors.append(str(d)+': invalid committed statement count')
  for x,y,z in zip(a['nodes'],b['nodes'],wal['nodes']):
   growth=y['logical_bytes']-x['logical_bytes']
   if growth<0 or growth!=z['logical_growth_bytes'] or abs(z['kib_per_committed_statement']-growth/1024/count)>1e-9:errors.append(str(d)+': WAL arithmetic mismatch')
  load=json.loads((d/('load-clean.json' if category=='write-trace' else 'load.json')).read_text())
  window_load=json.loads((d/('load-trace.json' if category=='write-trace' else 'load.json')).read_text())
  duration=float(window_load.get('extra',{}).get('total_elapsed_sec',window_load['duration_sec']+2))
  if scalar(t,'max_us')>(duration+5)*1000000:errors.append(str(raw)+': impossible since-boot latency remains')
  rows.append(dict(category=category,label=label,leader_pid=leader_pid,leader_calls_8s=leader,leader_completed=leader_completed,all_calls_8s=total,leader_max_ms=scalar(t,'leader_max_us')/1000,all_max_ms=scalar(t,'max_us')/1000,unmatched_exits_excluded=scalar(t,'unmatched_exit'),wal_phase=phase,wal_committed_statements=count,leader_wal_growth_bytes=wal['leader']['logical_growth_bytes'],leader_wal_kib_per_statement=wal['leader']['kib_per_committed_statement'],load_errors=load['errors']))
if len(rows)!=13:errors.append('Expected 13 corrected W2 samples')
analysis=(base/'write-trace/_analysis.txt').read_text()
if '\t-\n' in analysis or '?' in analysis:errors.append('WAL placeholders remain')
report={'samples':rows,'issues':errors,'passed':not errors}
(base/'采集修复核验.json').write_text(json.dumps(report,ensure_ascii=False,indent=2),encoding='utf-8')
lines=['# W2 采集修复结果核验','','统计口径：fdatasync为各次8秒探针窗口的原始次数；WAL为完整负载（含预热）排空队列并追平副本后的文件增长，除以实际已提交INSERT行数。两种窗口不同，不直接相除得到每请求同步次数。','']
for category in ['write-trace','fdatasync']:
 lines+=['## '+category,'','|配置|Leader fdatasync/8s|全节点次数/8s|Leader最大耗时ms|未配对退出（已排除）|Leader WAL增长MiB|KiB/已提交写|负载错误|','|---|---:|---:|---:|---:|---:|---:|---:|']
 for x in rows:
  if x['category']==category:lines.append(f"|{x['label']}|{x['leader_calls_8s']}|{x['all_calls_8s']}|{x['leader_max_ms']:.3f}|{x['unmatched_exits_excluded']}|{x['leader_wal_growth_bytes']/1048576:.3f}|{x['leader_wal_kib_per_statement']:.5f}|{x['load_errors']}|")
 lines.append('')
lines+=['## 修复范围与限制','','原来的Leader=0是内核PID和发行版PID不一致造成的过滤错误。当前按命名空间inode隔离，通过task_struct取得发行版进程ID，再匹配Leader；仅按comm=rqlited过滤不能区分5个节点。','直方图只接收匹配入口时间戳的退出事件；未配对退出另外统计，真实长尾不删除。','WAL原始before/after字节在旧_env.txt中已存在，旧汇总未填。当前保留5节点逻辑字节与分配字节，不用整个目录du大小冒充WAL，也不用去掉预热后的QPS推算完整窗口写入数。','queue模式通过SELECT 1的queue&wait屏障等待先前写入完成；这条屏障不插入smoke行。之后等待所有副本应用到Leader的捕获索引，再采样WAL。','重新运行7组write-trace的4类阶段及6组fdatasync，已覆盖原结果目录。W0的两份有同类直方图风险的追踪脚本也已加入口配对检查并重跑；W1、W2混合读与大快照结果未覆盖。','为避免另一个会话重建集群，最终W2重跑使用独立运行目录/root/rqlite-w2fix-20261215、SSD子目录/data/rqlite-replay-20261215-w2fix、HTTP端口14001/14003/14005/14007/14009。先等待其他rqlite实验结束，并在运行中检查外部rqlite负载；发现并发即拒绝该轮。资源仍为12逻辑CPU、9GB内存配置、4GB swap。','W2重跑从受控的100k orders、空smoke开始，逐配置累积写入；每次前后的真实行数保留在wal-*-before/after.json。它不能恢复旧W1末尾未归档的数据库逐字节状态，不能将前后吞吐差异归因于采集修复带来的性能优化。','修复前数据和脚本保存在07_优化对比/环境核验/W2采集修复前备份.tar.gz。','']
lines+=['核验结果：'+('通过，13组均通过计数、直方图和WAL算术一致性检查。' if not errors else '未通过：'+repr(errors))]
(base/'采集修复核验.md').write_text('\n'.join(lines),encoding='utf-8')
(base/'采集修复状态.md').write_text('修复重跑与核验已完成，当前write-trace和fdatasync目录为已覆盖的最终结果。详见采集修复核验.md/json。\n' if not errors else '核验未通过，不应使用，详见采集修复核验.json。\n',encoding='utf-8')
print(json.dumps(report,ensure_ascii=False,indent=2))
if errors:sys.exit(1)
