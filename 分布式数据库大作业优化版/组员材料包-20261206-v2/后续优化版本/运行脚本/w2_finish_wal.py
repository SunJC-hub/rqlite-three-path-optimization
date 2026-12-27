import sys,json
from pathlib import Path
d=Path(sys.argv[1]);phase=sys.argv[2]
a=json.loads((d/f'wal-{phase}-before.json').read_text());b=json.loads((d/f'wal-{phase}-after.json').read_text())
statements=b['smoke_rows']-a['smoke_rows']
rows=[]
for x,y in zip(a['nodes'],b['nodes']):
 delta=y['logical_bytes']-x['logical_bytes'];physical=y['allocated_bytes']-x['allocated_bytes']
 if delta<0:raise RuntimeError('WAL reset during measured window')
 rows.append(dict(node=x['node'],logical_growth_bytes=delta,allocated_growth_bytes=physical,kib_per_committed_statement=delta/1024/statements if statements else None))
if statements<=0:raise RuntimeError('No committed writes')
result=dict(phase=phase,scope='entire workload including warmup, after queue drain and replica catchup',committed_statements=statements,queue_drain='SELECT 1 via queue&wait',leader=rows[0],all_nodes_logical_growth_bytes=sum(x['logical_growth_bytes'] for x in rows),nodes=rows)
(d/f'wal-{phase}.json').write_text(json.dumps(result,indent=2))
