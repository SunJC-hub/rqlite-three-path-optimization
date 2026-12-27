import subprocess, time, json, urllib.request, urllib.parse, hashlib, sys, os, signal
from pathlib import Path

HERE=Path(__file__).resolve().parent
RES=HERE.parent/'结果'/'正式'
ROOT=Path('/data/rqlite-two-20261216-formal')
BIN=Path('/root/rqlite-course/bin')
PORTS=[4001,4003,4005,4007,4009]
nodes=[]

def log(s): print(time.strftime('[%H:%M:%S] ')+s,flush=True)
def request(port,path,body=None,timeout=90):
    data=None if body is None else json.dumps(body).encode()
    r=urllib.request.Request(f'http://127.0.0.1:{port}/{path}',data=data,headers={'Content-Type':'application/json'})
    with urllib.request.urlopen(r,timeout=timeout) as f:
        b=f.read()
        return json.loads(b) if b else {}
def save(p,v): p.write_text(json.dumps(v,ensure_ascii=False,indent=2),encoding='utf-8')
def stop():
    for p,f in nodes:
        if p.poll() is None:p.terminate()
    for p,f in nodes:
        try:p.wait(timeout=15)
        except subprocess.TimeoutExpired:p.kill();p.wait()
        f.close()
    nodes.clear()
def wait(port):
    for _ in range(160):
        try:request(port,'status',timeout=1);return
        except Exception:time.sleep(.25)
    raise RuntimeError(f'node {port} failed')
def stable():
    for _ in range(240):
        try:
            states=[request(p,'status',timeout=2)['store'] for p in PORTS]
            idx=states[0]['raft']['last_log_index']
            if all(len(s['nodes'])==5 and s['ready'] and s['raft']['applied_index']>=idx for s in states):return
        except Exception:pass
        time.sleep(.25)
    raise RuntimeError('cluster membership/catchup timeout')
def setup(name):
    stop()
    if subprocess.run(['mountpoint','-q','/data']).returncode:
        subprocess.run(['mount','LABEL=rqlite-data','/data'],check=True)
    d=RES/name; d.mkdir(parents=True,exist_ok=False)
    root=ROOT/name; root.mkdir(parents=True,exist_ok=False)
    for i,port in enumerate(PORTS,1):
        f=(d/f'node{i}.log').open('w')
        args=[str(BIN/'rqlited'),'-node-id',str(i),'-http-addr',f'127.0.0.1:{port}','-raft-addr',f'127.0.0.1:{port+1}','-http-pprof','-raft-snap','1000000000','-raft-snap-wal-size','0']
        if i>1:args+=['-join','127.0.0.1:4002']
        if i>3:args+=['-raft-non-voter']
        args+=[str(root/f'node.{i}')]
        p=subprocess.Popen(args,stdout=f,stderr=subprocess.STDOUT,start_new_session=True);nodes.append((p,f));wait(port)
    time.sleep(2)
    stable()
    save(d/'schema.json',request(4001,'db/execute',[
      'CREATE TABLE smoke(id INTEGER PRIMARY KEY, v TEXT)',
      'CREATE TABLE orders(id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL, amount REAL NOT NULL, status TEXT NOT NULL, created_at INTEGER NOT NULL, payload TEXT)']))
    with (d/'preload.log').open('w') as f:
        subprocess.run([str(BIN/'rqload'),'-mode','preload','-addr','127.0.0.1:4001','-rows','20000','-batch','256','-concurrency','2','-summary',str(d/'preload.json')],stdout=f,stderr=subprocess.STDOUT,check=True)
    stable()
    for port in PORTS:
        for attempt in range(20):
            try:
                save(d/f'snapshot-{port}.json',request(port,'snapshot?trailing_logs=1000',[]));break
            except Exception:
                if attempt==19:raise
                time.sleep(.5)
    time.sleep(1)
    save(d/'environment.json',{'name':name,'data_root':str(root),'nproc':os.cpu_count(),'uname':subprocess.check_output(['uname','-a'],text=True),'meminfo':Path('/proc/meminfo').read_text(),'mount':subprocess.check_output(['findmnt','/data'],text=True),'start':time.strftime('%Y-%m-%dT%H:%M:%S%z'),'leader':request(4001,'leader'),'status':request(4001,'status')})
    return d
def verify(d,expected):
    checks={}
    for port in PORTS:
        for _ in range(80):
            r=request(port,'db/query?level=none&q='+urllib.parse.quote('SELECT COUNT(*),MIN(id),MAX(id) FROM smoke'))
            if r.get('results',[{}])[0].get('values',[[None]])[0][0]==expected:break
            time.sleep(.25)
        checks[str(port)]=r
    checks['expected_acknowledged_rows']=expected
    checks['valid']=all(checks[str(p)]['results'][0]['values'][0]==[expected,1,expected] for p in PORTS)
    checks['integrity']=request(4001,'db/query',['PRAGMA integrity_check'])
    save(d/'verify.json',checks)
    if not checks['valid'] or checks['integrity']['results'][0]['values']!=[['ok']]:raise RuntimeError('verification failed: '+str(d))
def run(kind,strategy,rep):
    name=f'{kind}-{strategy}-r{rep}';log('START '+name);d=setup(name)
    fixed=strategy=='fixed128'
    args=[str(HERE/('rqadapt_dynamic' if kind=='A' else 'rqadapt_mixed')),'-addr','127.0.0.1:4001','-concurrency','8','-target-p99','100ms','-min-batch','128' if fixed else '1','-max-batch','128','-initial-batch','128' if fixed else '8','-summary',str(d/'summary.json'),'-label',name,'-transaction=true']
    if kind=='A':args+=['-csv',str(d/'batches.csv'),'-warmup','0s']
    else:args+=['-duration','30s','-warmup','2s']
    save(d/'command.json',args)
    with (d/'stdout.log').open('w') as f:
        p=subprocess.Popen(args,stdout=f,stderr=subprocess.STDOUT)
        if kind=='B':
            time.sleep(10)
            with (d/'read.log').open('w') as rf:
                rp=subprocess.Popen([str(BIN/'rqload'),'-mode','read','-addr','127.0.0.1:4001','-concurrency','8','-level','weak','-rows','20000','-duration','12s','-warmup','1s','-summary',str(d/'interference.json')],stdout=rf,stderr=subprocess.STDOUT)
                rp.wait(timeout=90)
            assert rp.returncode==0
        p.wait(timeout=600)
        assert p.returncode==0
    s=json.loads((d/'summary.json').read_text())
    if kind=='A':
        expected=s['acknowledged_statements'];assert s['error_statements']==0 and expected==s['offered_statements']
    else:
        expected=int((d/'stdout.log').read_text().split('ALL_ACKNOWLEDGED=')[1].splitlines()[0]);assert s['errors']==0
        read=json.loads((d/'interference.json').read_text());assert read['errors']==0 and read['requests']>0
    verify(d,expected)
    log(f'DONE {name}: stmt/s={s["statements_per_sec"]:.1f}, p99_ms={s.get("e2e_p99_us",s.get("p99_us"))/1000:.3f}, verified_rows={expected}')
    stop()
if __name__=='__main__':
    if subprocess.run(['mountpoint','-q','/data']).returncode:
        subprocess.run(['mount','LABEL=rqlite-data','/data'],check=True)
    RES.mkdir(parents=True,exist_ok=True);ROOT.mkdir(exist_ok=True)
    assert subprocess.run(['mountpoint','-q','/data']).returncode==0
    assert os.cpu_count()==12
    # Refuse to disturb any workload already using these ports.
    for p in PORTS:
        import socket
        with socket.socket() as sock:
            sock.settimeout(.2);assert sock.connect_ex(('127.0.0.1',p))!=0,f'port {p} busy'
    save(HERE.parent/'provenance.json',{str(p):hashlib.sha256(p.read_bytes()).hexdigest() for p in [HERE/'rqadapt_original.go',HERE/'rqadapt_mixed.go',HERE/'rqadapt_dynamic.go',BIN/'rqlited',BIN/'rqload']})
    try:
        for kind in (sys.argv[1:] or ['B','A']):
            for rep in range(1,6):
                order=['adaptive','fixed128'] if rep%2 else ['fixed128','adaptive']
                for strategy in order:run(kind,strategy,rep)
        log('ALL_COMPLETE')
    finally:stop()
