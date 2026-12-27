from pathlib import Path
import os,sys,time,json,signal,subprocess,shutil,urllib.request,urllib.parse,re
DEST=Path(__file__).resolve().parent.parent
RT=Path('/root/rqlite-w2fix-20261215'); DATA=Path('/data/rqlite-replay-20261215-w2fix');BASE=14001
OUT=DEST/'W0-W2_本次重跑/结果/w2'
log=DEST/'执行日志/W2隔离采集修复.log';log.parent.mkdir(exist_ok=True)
stream=log.open('w',buffering=1)
def say(x):print(x,flush=True);stream.write(str(x)+'\n')
def external():
 found=[]
 for p in Path('/proc').iterdir():
  if not p.name.isdigit():continue
  try:a=(p/'cmdline').read_bytes().split(b'\0');exe=a[0].decode(errors='replace')
  except OSError:continue
  if Path(exe).name.startswith(('rqlited','rqload','rqrouter')) and not exe.startswith(str(RT)+'/'):found.append((int(p.name),exe))
 return found
def guard():
 x=external()
 if x:raise RuntimeError('External benchmark detected; rejecting concurrent sample: '+repr(x))
def run(args,name,env=None):
 guard();say('START '+time.strftime('%F %T')+' '+name)
 with (DEST/'执行日志'/name).open('w') as f:
  p=subprocess.Popen(args,stdout=f,stderr=subprocess.STDOUT,env=env,start_new_session=True)
  try:
   while p.poll() is None:guard();time.sleep(1)
   guard()
   if p.returncode:raise RuntimeError(f'{name}: exit={p.returncode}; inspect log')
  except BaseException:
   try:os.killpg(p.pid,signal.SIGTERM)
   except ProcessLookupError:pass
   p.wait();raise
 say('DONE '+time.strftime('%F %T')+' '+name)
def http(port,path,payload=None):
 req=urllib.request.Request(f'http://127.0.0.1:{port}'+path,data=json.dumps(payload).encode() if payload is not None else None,headers={'Content-Type':'application/json'})
 with urllib.request.urlopen(req,timeout=35) as f:return json.load(f)
def stop():
 for n in range(1,6):
  p=RT/f'node.{n}.pid'
  if not p.exists():continue
  try:
   pid=int(p.read_text());cmd=Path(f'/proc/{pid}/cmdline').read_bytes().split(b'\0')[0].decode()
   if cmd==str(RT/'bin/rqlited'):os.kill(pid,signal.SIGCONT);os.kill(pid,signal.SIGTERM)
  except (OSError,ValueError):pass
 time.sleep(1)
def main():
 assert subprocess.check_output(['nproc'],text=True).strip()=='12'
 subprocess.run(['mountpoint','-q','/data']).returncode==0 or subprocess.run(['mount','LABEL=rqlite-data','/data'],check=True)
 assert subprocess.check_output(['findmnt','-n','-o','LABEL','/data'],text=True).strip()=='rqlite-data'
 # Wait until the other C8 task releases both benchmark clients and its cluster.
 quiet=None;announced=False
 while True:
  x=external()
  if x:
   if not announced:say('WAITING for other benchmark: '+repr(x));announced=True
   quiet=None
  else:
   quiet=quiet or time.monotonic()
   if time.monotonic()-quiet>=10:break
  time.sleep(2)
 for name in ['bin','scripts','logs','results']: (RT/name).mkdir(parents=True,exist_ok=True)
 for name in ['rqlited','rqload']:shutil.copy2('/root/rqlite-replay-20261215/bin/'+name,RT/'bin'/name)
 for p in (DEST/'最终运行脚本').glob('w2_*'):shutil.copy2(p,RT/'scripts'/p.name)
 assert DATA.resolve()==Path('/data/rqlite-replay-20261215-w2fix')
 DATA.mkdir(exist_ok=True)
 for n in range(1,6):
  p=DATA/f'node.{n}'
  if p.exists():shutil.rmtree(p)
  p.mkdir()
 result=RT/'results/w2'
 result.parent.mkdir(exist_ok=True)
 if not result.exists():result.symlink_to(OUT,target_is_directory=True)
 guard()
 for n in range(1,6):
  hp=BASE+2*(n-1)
  args=[str(RT/'bin/rqlited'),'-node-id',str(n),'-http-addr',f'127.0.0.1:{hp}','-raft-addr',f'127.0.0.1:{hp+1}','-http-pprof','-raft-snap','1000000000','-raft-snap-wal-size','0']
  if n>1:args+=['-join',f'127.0.0.1:{BASE+1}']
  if n>=4:args+=['-raft-non-voter']
  args+=[str(DATA/f'node.{n}')]
  f=(RT/f'logs/node.{n}.log').open('w');p=subprocess.Popen(args,stdout=f,stderr=subprocess.STDOUT,start_new_session=True);f.close();(RT/f'node.{n}.pid').write_text(str(p.pid))
  for i in range(120):
   guard()
   try:
    with urllib.request.urlopen(f'http://127.0.0.1:{hp}/readyz',timeout=2) as f:f.read()
    break
   except Exception:
    if p.poll() is not None:raise RuntimeError('node start failed; inspect '+str(RT/f'logs/node.{n}.log'))
    time.sleep(.5)
  else:raise RuntimeError('readyz timeout')
 # readyz is plain text on some versions; status JSON is used by the readiness helper below.
 schema=['CREATE TABLE IF NOT EXISTS smoke(id INTEGER PRIMARY KEY, v TEXT)','CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, amount REAL NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL, payload TEXT)','CREATE INDEX IF NOT EXISTS idx_orders_user ON orders(user_id)','CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status)']
 http(BASE,'/db/execute',schema)
 env=os.environ.copy();env.update(PROJ=str(RT),ROOT=str(DATA),LEADER=f'127.0.0.1:{BASE}',RQLITE_HTTP_BASE_PORT=str(BASE),W2_RESULT_ROOT=str(OUT),PATH='/usr/local/go/bin:'+env['PATH'])
 run([str(RT/'bin/rqload'),'-mode','preload','-addr',env['LEADER'],'-rows','100000','-batch','256','-concurrency','4','-summary',str(DEST/'环境核验/W2修复_preload.json')],'W2修复_preload.log',env)
 assert json.loads((DEST/'环境核验/W2修复_preload.json').read_text())['errors']==0
 metadata=dict(runtime=str(RT),data_root=str(DATA),http_ports=list(range(BASE,BASE+9,2)),leader_pid=int((RT/'node.1.pid').read_text()),processors=12,orders_rows=100000,initial_smoke_rows=0,concurrency_check='reject if any external rqlited/rqload/rqrouter is observed')
 (DEST/'环境核验/W2修复_隔离环境.json').write_text(json.dumps(metadata,indent=2))
 run(['bash',str(RT/'scripts/w2_trace_write.sh')],'w2_trace_write.sh.log',env)
 run(['bash',str(RT/'scripts/w2_fdatasync_pernode.sh')],'w2_fdatasync_pernode.sh.log',env)
 say('CORRECTED_BASELINES_DONE '+time.strftime('%F %T'))
try:main()
finally:stop();stream.close()
