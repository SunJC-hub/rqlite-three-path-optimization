import json,sys,time,urllib.request,urllib.parse,os
from pathlib import Path
root=Path(sys.argv[1]);output=Path(sys.argv[2]);base=int(os.environ.get('RQLITE_HTTP_BASE_PORT','4001'))
def get(port,path):
 with urllib.request.urlopen(f'http://127.0.0.1:{port}'+path,timeout=10) as r:return json.load(r)
count=get(base,'/db/query?'+urllib.parse.urlencode({'level':'weak','q':'SELECT COUNT(*) FROM smoke'}))['results'][0]['values'][0][0]
target=get(base,'/status')['store']['raft']['applied_index']
for _ in range(200):
 if all(get(p,'/status')['store']['raft']['applied_index']>=target for p in [base+2,base+4,base+6,base+8]):break
 time.sleep(.05)
else:raise RuntimeError('replicas did not catch up before WAL capture')
rows=[]
for n in range(1,6):
 path=root/f'node.{n}/db.sqlite-wal'
 try:st=path.stat();logical=st.st_size;allocated=st.st_blocks*512;exists=True
 except FileNotFoundError:logical=allocated=0;exists=False
 rows.append(dict(node=n,path=str(path),exists=exists,logical_bytes=logical,allocated_bytes=allocated))
output.write_text(json.dumps(dict(time_ns=time.time_ns(),smoke_rows=count,leader_applied=target,nodes=rows),indent=2))
