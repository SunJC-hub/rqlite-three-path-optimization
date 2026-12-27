"""Paired transaction ablation of the final feedback controller."""
import argparse
import csv
from datetime import datetime
import hashlib
import re
import socket
import statistics
import subprocess
import tempfile
from pathlib import Path

import run as cluster
from run_feedback_dynamic import read_json

DURATION = 30
STRATEGIES = ('tx_on', 'tx_off')


def build_client(directory, rate):
    canonical = cluster.HERE.parents[1] / '优化版本' / '代码' / 'rqadapt_build.go'
    directory.mkdir()
    source = canonical.read_text(encoding='utf-8')
    (directory / canonical.name).write_bytes(canonical.read_bytes())
    # Change only the benchmark's arrival schedule on a copy.
    schedule = f'\tspecs := []phaseSpec{{{{"warmup", 0, 2, {rate}}}, {{"steady", 2, {DURATION}, {rate}}}}}'
    source, count = re.subn(r'^\tspecs := \[\]phaseSpec\{\{"low1".*$', schedule, source, flags=re.M)
    if count != 1 or source.count('specs[7].End') != 1:
        raise RuntimeError('Arrival schedule in rqadapt_build.go changed; update the ablation harness')
    source = source.replace('specs[7].End', 'specs[len(specs)-1].End')
    generated = directory / 'rqadapt_tx_workload.go'
    generated.write_text(source, encoding='utf-8')
    binary = directory / 'ablation'
    subprocess.run(['/usr/local/go/bin/go', 'build', '-tags', 'rqadapt',
                    '-o', str(binary), str(generated)], check=True)
    inputs = [directory/canonical.name, generated, binary, cluster.BIN/'rqlited', cluster.BIN/'rqload']
    cluster.save(directory.parent/'provenance.json',
                 {str(path): hashlib.sha256(path.read_bytes()).hexdigest() for path in inputs})
    return binary


def run_case(strategy, rep, binary, rate):
    name = f'TX-{strategy}-r{rep}'
    cluster.log('START ' + name)
    directory = cluster.setup(name)
    wal = cluster.ROOT / name / 'node.1' / 'db.sqlite-wal'
    wal_before = wal.stat().st_size
    args = [str(binary), '-workload', 'dynamic', '-addr', '127.0.0.1:4001',
            '-concurrency', '8', '-target-p99', '100ms', '-min-batch', '8',
            '-max-batch', '128', '-initial-batch', '128', '-flush-after', '25ms',
            '-feedback=true', '-transaction=' + ('true' if strategy == 'tx_on' else 'false'),
            '-label', name, '-csv', str(directory/'batches.csv'),
            '-summary', str(directory/'summary.json')]
    cluster.save(directory/'command.json', args)
    with (directory/'stdout.log').open('w') as log:
        subprocess.run(args, stdout=log, stderr=subprocess.STDOUT, timeout=600, check=True)
    wal_after = wal.stat().st_size
    summary = read_json(directory/'summary.json')
    expected = rate * DURATION
    if (summary['offered_statements'] != expected or summary['acknowledged_statements'] != expected
            or summary['error_statements'] or not summary.get('feedback_timeline')):
        raise RuntimeError(f'Invalid write or feedback results: {directory}')
    cluster.verify(directory, expected)
    cluster.save(directory/'wal.json', {'before_bytes': wal_before, 'after_bytes': wal_after})
    with (directory/'batches.csv').open() as f:
        completed = sum(int(batch['batch']) for batch in csv.DictReader(f)
                        if batch['ok'] == 'true' and 2 <= float(batch['end_s']) < DURATION)
    steady = summary['phases'][1]
    cluster.log(f'DONE {name}: steady p99={steady["e2e_p99_us"]/1000:.2f}ms; ack={expected}')
    return dict(strategy=strategy, rep=rep, offered_sql_s=rate,
                completed_sql_s_2_30=completed/(DURATION-2),
                throughput_including_drain=summary['statements_per_sec'],
                steady_e2e_p99_ms=steady['e2e_p99_us']/1000,
                steady_over_100ms_pct=100*steady['slo_violations']/steady['statements'],
                batch_service_p99_ms=summary['service_p99_us']/1000,
                wal_net_bytes_per_sql=(wal_after-wal_before)/expected,
                queue_peak=summary['max_queue'],
                drain_s=max(0, summary['duration_sec']-DURATION),
                generator_lag_ms=summary['max_generator_lag_ms'])


def summarize(directory, rows):
    with (directory/'逐轮.csv').open('w', newline='', encoding='utf-8-sig') as f:
        writer = csv.DictWriter(f, list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    groups = {}
    for strategy in STRATEGIES:
        runs = [row for row in rows if row['strategy'] == strategy]
        if runs:
            groups[strategy] = {'n': len(runs), **{
                key: statistics.median(row[key] for row in runs)
                for key in runs[0] if key not in ('strategy', 'rep')
            }}
    cluster.save(directory/'汇总.json', groups)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--reps', type=int, default=5)
    parser.add_argument('--write-rate', type=int, default=5000, help='planned SQL/s (default: 5000)')
    args = parser.parse_args()
    if args.reps < 1 or not 1 <= args.write_rate <= 50000:
        parser.error('reps must be positive and write-rate must be in 1..50000 SQL/s')
    for port in range(4001, 4011):
        with socket.socket() as sock:
            sock.settimeout(.2)
            if sock.connect_ex(('127.0.0.1', port)) == 0:
                raise RuntimeError(f'Port {port} already in use')
    if subprocess.run(['mountpoint', '-q', '/data']).returncode:
        subprocess.run(['mount', 'LABEL=rqlite-data', '/data'], check=True)
    directory = cluster.HERE.parent/'结果'/'新版事务消融'/datetime.now().strftime('%Y%m%d-%H%M%S-%f')
    directory.mkdir(parents=True)
    cluster.RES = directory
    binary = build_client(directory/'build', args.write_rate)
    rows = []
    for rep in range(1, args.reps+1):
        for strategy in STRATEGIES if rep % 2 else reversed(STRATEGIES):
            with tempfile.TemporaryDirectory(prefix='rqlite-tx-ablation-', dir='/data') as temp:
                cluster.ROOT = Path(temp)
                try:
                    rows.append(run_case(strategy, rep, binary, args.write_rate))
                    summarize(directory, rows)
                finally:
                    cluster.stop()
    print(directory, flush=True)


if __name__ == '__main__':
    main()
