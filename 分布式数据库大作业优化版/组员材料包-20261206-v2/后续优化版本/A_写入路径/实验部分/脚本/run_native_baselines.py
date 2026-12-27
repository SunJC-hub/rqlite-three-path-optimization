"""Run the five native rqlite write baselines on a fresh cluster per sample."""
import argparse
import hashlib
import socket
import subprocess
import tempfile
import time
from datetime import datetime
from pathlib import Path

import run as cluster
from run_feedback_dynamic import read_json

CONFIGS = {
    'static-b8': (8, False, False),
    'static-b32': (32, False, False),
    'static-b64': (64, False, False),
    'tx-b64': (64, True, False),
    'queued-b1': (1, False, True),
}


def run_case(name, rep):
    batch, transaction, queue = CONFIGS[name]
    run_name = f'{name}-r{rep}'
    cluster.log('START ' + run_name)
    out = cluster.setup(run_name)
    wal = cluster.ROOT/run_name/'node.1'/'db.sqlite-wal'
    wal_before = wal.stat().st_size
    client = str(cluster.BIN/'rqload')
    addr = '127.0.0.1:4001'
    writer_args = [
        client, '-mode', 'write', '-addr', addr, '-concurrency', '8', '-batch', str(batch),
        '-write-sql', 'INSERT INTO smoke(v) VALUES(?)', '-write-with-id=false',
        '-transaction=' + str(transaction).lower(), '-queue=' + str(queue).lower(),
        '-duration', '30s', '-warmup', '2s', '-label', name,
        '-summary', str(out/'summary.json'), '-csv', str(out/'lat.csv'),
    ]
    reader_args = [client, '-mode', 'read', '-addr', addr, '-concurrency', '8', '-level', 'weak',
                   '-rows', '20000', '-duration', '12s', '-warmup', '1s',
                   '-summary', str(out/'interference.json')]
    cluster.save(out/'command.json', writer_args)
    cluster.save(out/'read-command.json', reader_args)
    with (out/'stdout.log').open('w') as writer_log, (out/'read.log').open('w') as reader_log:
        writer = subprocess.Popen(writer_args, stdout=writer_log, stderr=subprocess.STDOUT)
        started = time.monotonic()
        try:
            time.sleep(max(0, started + 10 - time.monotonic()))
            if writer.poll() is not None:
                raise RuntimeError(f'Write workload exited before reads: {out}')
            cluster.save(out/'read-timing.json', {'launch_s_after_writer_spawn': time.monotonic()-started})
            subprocess.run(reader_args, stdout=reader_log, stderr=subprocess.STDOUT,
                           timeout=90, check=True)
            code = writer.wait(timeout=600)
            if code:
                raise subprocess.CalledProcessError(code, writer_args)
        finally:
            if writer.poll() is None:
                writer.kill()
                writer.wait()
    wal_after = wal.stat().st_size
    write = read_json(out/'summary.json')
    read = read_json(out/'interference.json')
    cluster.save(out/'env.json', {
        'config': name, 'rep': rep, 'leader_port': 4001, 'fresh_cluster': True,
        'smoke_rows_before': 0, 'wal_before_bytes': wal_before, 'wal_after_bytes': wal_after,
        'wal_growth_mb': (wal_after-wal_before)//1048576, 'duration': '30s', 'warmup': '2s',
        'interference': '12s', 'target_p99_ms': 100,
    })
    if write['statements'] <= 0 or read['requests'] <= 0:
        raise RuntimeError(f'No successful writes or no read samples: {out}')
    if queue:
        # Check that queued writes have drained only after the measured WAL sample.
        barrier = cluster.request(4001, 'db/execute?queue&wait&timeout=60s',
                                  [["INSERT INTO smoke(v) VALUES(?)", "verification-barrier"]], timeout=75)
        cluster.save(out/'queue-barrier.json', barrier)
        if barrier.get('error') or any(r.get('error') for r in barrier.get('results', [])):
            raise RuntimeError(f'Queue drain barrier failed: {out}')
    total = cluster.request(4001, 'db/query?level=weak&q=SELECT%20COUNT(*)%20FROM%20smoke')
    count = total['results'][0]['values'][0][0]
    if count - int(queue) < write['statements']:
        raise RuntimeError(f'Committed row count below post-warmup successes: {out}')
    cluster.verify(out, count)
    # Preserve client errors as measurements; asynchronous ACKs have different semantics.
    cluster.log(f'DONE {run_name}: stmt/s={write["statements_per_sec"]:.1f}, '
                f'write_errors={write["errors"]}, read_errors={read["errors"]}')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--reps', type=int, default=5)
    args = parser.parse_args()
    if args.reps < 1:
        parser.error('--reps must be positive')
    for port in range(4001, 4011):
        with socket.socket() as sock:
            sock.settimeout(.2)
            if sock.connect_ex(('127.0.0.1', port)) == 0:
                raise RuntimeError(f'Port {port} already in use')
    if subprocess.run(['mountpoint', '-q', '/data']).returncode:
        subprocess.run(['mount', 'LABEL=rqlite-data', '/data'], check=True)
    result = cluster.HERE.parent/'结果'/'本机五组基线复跑'/datetime.now().strftime('%Y%m%d-%H%M%S-%f')
    result.mkdir(parents=True)
    cluster.RES = result
    cluster.save(result/'provenance.json', {
        str(p): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in (Path(__file__), cluster.BIN/'rqlited', cluster.BIN/'rqload')
    })
    for rep in range(1, args.reps+1):
        order = list(CONFIGS)
        shift = (rep-1) % len(order)
        for name in order[shift:]+order[:shift]:
            with tempfile.TemporaryDirectory(prefix='rqlite-native-baseline-', dir='/data') as temp:
                cluster.ROOT = Path(temp)
                try:
                    run_case(name, rep)
                finally:
                    cluster.stop()
    print(result, flush=True)


if __name__ == '__main__':
    main()
