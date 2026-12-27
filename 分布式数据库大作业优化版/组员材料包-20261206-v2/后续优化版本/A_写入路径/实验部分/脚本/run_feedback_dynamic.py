import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import socket
import statistics
import subprocess
import shutil
import tempfile
import time
from datetime import datetime

import run as cluster

STRATEGIES = {
    'fixed128': (128, 128, '0ms', False),
    'feedback_flush': (8, 128, '25ms', True),
}

def read_json(path):
    return json.loads(path.read_text(encoding='utf-8'))

def summarize(directory, results):
    fields = ['strategy', 'rep', 'stmt_s', 'e2e_p99_ms', 'service_p99_ms',
              'max_queue', 'generator_lag_ms', 'drain_s', 'end_to_end_over_100ms_pct']
    if 'read_p99_ms' in results[0]:
        fields += ['read_p99_ms', 'read_req_s', 'read_start_s']
    with (directory / '逐轮.csv').open('w', newline='', encoding='utf-8-sig') as f:
        writer = csv.DictWriter(f, fields)
        writer.writeheader()
        writer.writerows(results)
    with (directory / '分阶段.csv').open('w', newline='', encoding='utf-8-sig') as f:
        writer = csv.writer(f)
        writer.writerow(['strategy', 'rep', 'phase', 'start_s', 'end_s', 'offered_sql_s',
                         'completed_sql_s', 'e2e_p99_ms', 'over_100ms_pct',
                         'previous_arrivals_drain_s'])
        for row in results:
            prefix = 'B' if 'read_p99_ms' in row else 'A'
            name = f'{prefix}-{row["strategy"]}-r{row["rep"]}'
            summary = read_json(directory / name / 'summary.json')
            phases = summary['phases']
            completed = [0] * len(phases)
            downshifts = {i: 0.0 for i in range(1, len(phases))
                          if phases[i]['offered_rate'] < phases[i-1]['offered_rate']}
            with (directory / name / 'batches.csv').open() as batches:
                for batch in csv.DictReader(batches):
                    end = float(batch['end_s'])
                    oldest = float(batch['oldest_arrival_s'])
                    for i, drain in downshifts.items():
                        boundary = phases[i]['start_s']
                        if oldest < boundary:
                            downshifts[i] = max(drain, end-boundary)
                    for i, phase in enumerate(phases):
                        if phase['start_s'] <= end < phase['end_s']:
                            completed[i] += int(batch['batch'])
                            break
            for i, (phase, count) in enumerate(zip(phases, completed)):
                duration = phase['end_s'] - phase['start_s']
                writer.writerow([row['strategy'], row['rep'], phase['name'], phase['start_s'],
                                 phase['end_s'], phase['offered_rate'], count/duration,
                                 phase['e2e_p99_us']/1000,
                                 100*phase['slo_violations']/phase['statements'],
                                 downshifts.get(i, '')])
    report = {}
    for strategy in STRATEGIES:
        runs = [r for r in results if r['strategy'] == strategy]
        if runs:
            report[strategy] = {'n': len(runs), **{
                k: statistics.median(r[k] for r in runs) for k in fields[2:]
            }}
    cluster.save(directory / '汇总.json', report)

def run_case(strategy, rep, binary, write_rate=None):
    mixed = write_rate is not None
    workload = 'mixed' if mixed else 'dynamic'
    name = f'{"B" if mixed else "A"}-{strategy}-r{rep}'
    cluster.log('START ' + name)
    d = cluster.setup(name)
    minimum, initial, flush, feedback = STRATEGIES[strategy]
    args = [str(binary), '-workload', workload, '-addr', '127.0.0.1:4001', '-concurrency', '8',
            '-target-p99', '100ms', '-min-batch', str(minimum), '-max-batch', '128',
            '-initial-batch', str(initial), '-flush-after', flush,
            '-feedback=' + str(feedback).lower(), '-transaction=true',
            '-label', name, '-csv', str(d/'batches.csv'), '-summary', str(d/'summary.json')]
    if mixed:
        args += ['-mixed-rate', str(write_rate)]
    cluster.save(d/'command.json', args)
    with (d/'stdout.log').open('w') as f:
        if mixed:
            read_start = run_mixed(d, args, f)
        else:
            subprocess.run(args, stdout=f, stderr=subprocess.STDOUT, timeout=600, check=True)
    s = read_json(d/'summary.json')
    expected = 30 * write_rate if mixed else 4_210_000
    if s['offered_statements'] != expected or s['acknowledged_statements'] != expected or s['error_statements']:
        raise RuntimeError(f'Unexpected write counts: {d}')
    cluster.verify(d, s['acknowledged_statements'])
    cluster.stop()
    cluster.log(f'DONE {name}: p99={s["e2e_p99_us"]/1000:.2f}ms')
    row = dict(strategy=strategy, rep=rep, stmt_s=s['statements_per_sec'],
                e2e_p99_ms=s.get('measured_e2e_p99_us', s['e2e_p99_us'])/1000,
                service_p99_ms=s['service_p99_us']/1000,
                max_queue=s['max_queue'], generator_lag_ms=s['max_generator_lag_ms'],
                drain_s=max(0,s['duration_sec']-s['arrival_duration_sec']),
                end_to_end_over_100ms_pct=100*sum(p['slo_violations'] for p in s['phases'])/expected)
    if mixed:
        read = read_json(d/'interference.json')
        row.update(end_to_end_over_100ms_pct=100*s['measured_slo_violations']/s['measured_statements'],
                   read_p99_ms=read['latency']['p99_us']/1000,
                   read_req_s=read['requests_per_sec'], read_start_s=read_start)
    return row

class ReadTimingError(RuntimeError):
    """The reader missed the required interference window."""


def run_mixed(directory, writer_args, writer_log):
    reader_args = [str(cluster.BIN/'rqload'), '-mode', 'read', '-addr', '127.0.0.1:4001',
                   '-concurrency', '8', '-level', 'weak', '-rows', '20000',
                   '-duration', '12s', '-warmup', '1s', '-summary', str(directory/'interference.json')]
    cluster.save(directory/'read-command.json', reader_args)
    writer = subprocess.Popen(writer_args, stdout=writer_log, stderr=subprocess.STDOUT)
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            with (directory/'stdout.log').open() as log:
                first = log.readline()
            if first.startswith('WRITE_START_NS='):
                start_ns = int(first.split('=', 1)[1])
                break
            if writer.poll() is not None:
                raise RuntimeError(f'Writer exited before reporting start: {directory}')
            time.sleep(.01)
        else:
            raise RuntimeError(f'Writer start marker timed out: {directory}')
        with (directory/'read.log').open('w') as log:
            time.sleep(max(0, (start_ns + 10_000_000_000 - time.time_ns())/1e9))
            launch_s = (time.time_ns() - start_ns)/1e9
            if launch_s > 10.25:
                cluster.save(directory/'read-timing.json', {'launch_s': launch_s, 'valid': False})
                raise ReadTimingError(f'Reader launch missed the window: {launch_s:.3f}s')
            subprocess.run(reader_args, stdout=log, stderr=subprocess.STDOUT, timeout=90, check=True)
        read = read_json(directory/'interference.json')
        reader_ns = round(datetime.fromisoformat(read['start']).timestamp()*1e6)*1000
        read_start = (reader_ns - start_ns)/1e9
        timing_ok = 9.95 <= read_start <= 10.25
        cluster.save(directory/'read-timing.json',
                     {'start_s': read_start, 'launch_s': launch_s, 'valid': timing_ok})
        if not timing_ok:
            raise ReadTimingError(f'Read workload missed the window: {read_start:.3f}s')
        if read['errors'] or not read['requests']:
            raise RuntimeError(f'Read verification failed: {directory}')
        code = writer.wait(timeout=600)
        if code:
            raise subprocess.CalledProcessError(code, writer_args)
        return read_start
    finally:
        if writer.poll() is None:
            writer.kill()
            writer.wait()

def main(mixed=False):
    parser = argparse.ArgumentParser(description='Mixed read/write benchmark' if mixed else 'Dynamic write benchmark')
    parser.add_argument('--reps', type=int, default=5,
                        help='paired rounds, one run per strategy (default: 5)')
    if mixed:
        parser.add_argument('--write-rate', type=int, default=50000, help='planned write SQL/s (default: 50000)')
        parser.add_argument('--only-round', type=int, metavar='N', help='run only pair N in a fresh directory')
    args = parser.parse_args()
    if args.reps < 1:
        parser.error('--reps must be positive')
    if mixed and not 1 <= args.write_rate <= 100000:
        parser.error('--write-rate must be between 1 and 100000')
    if mixed and args.only_round is not None and not 1 <= args.only_round <= args.reps:
        parser.error('--only-round must be within 1..--reps')
    if os.cpu_count() != 12:
        print(f'Note: current CPU count is {os.cpu_count()}, historical runs used 12.', flush=True)
    for port in range(4001,4011):
        with socket.socket() as sock:
            sock.settimeout(.2)
            if sock.connect_ex(('127.0.0.1',port)) == 0:
                raise RuntimeError(f'Port {port} already in use')
    if subprocess.run(['mountpoint','-q','/data']).returncode:
        subprocess.run(['mount','LABEL=rqlite-data','/data'],check=True)
    category = '反馈优化混合读写' if mixed else '反馈优化动态'
    dst = cluster.HERE.parent/'结果'/category/datetime.now().strftime('%Y%m%d-%H%M%S-%f')
    dst.mkdir(parents=True)
    cluster.RES = dst
    build = dst/'build'
    build.mkdir()
    source = build/'rqadapt_build.go'
    canonical = cluster.HERE.parents[1]/'优化版本'/'代码'/'rqadapt_build.go'
    shutil.copyfile(canonical, source)
    source_files = [source]
    if mixed:
        overlay = build/'mixed_workload.patch'
        shutil.copyfile(cluster.HERE/'mixed_workload.patch', overlay)
        source = build/'rqadapt_mixed_workload.go'
        subprocess.run(['patch', '--batch', '--forward', '--fuzz=0',
                        '-o', str(source), str(source_files[0]), '-i', str(overlay)], check=True)
        source_files.extend([source, overlay])
    binary = build/'dynamic'
    subprocess.run(['/usr/local/go/bin/go','build','-tags','rqadapt','-o',str(binary),str(source)],
                   check=True)
    cluster.save(dst/'provenance.json', {str(p):hashlib.sha256(p.read_bytes()).hexdigest()
                 for p in [binary,*source_files,cluster.BIN/'rqlited',cluster.BIN/'rqload']})
    # Alternate the starting strategy between paired rounds.
    strategies = list(STRATEGIES)
    results = []
    rounds = [args.only_round] if mixed and args.only_round is not None else range(1,args.reps+1)
    for rep in rounds:
        shift = (rep-1)%len(strategies)
        for strategy in strategies[shift:]+strategies[:shift]:
            for attempt in range(1, 4 if mixed else 2):
                try:
                    with tempfile.TemporaryDirectory(prefix='rqlite-feedback-',dir='/data') as temp:
                        cluster.ROOT = Path(temp)
                        try:
                            row = run_case(strategy,rep,binary,args.write_rate if mixed else None)
                        finally:
                            cluster.stop()
                except ReadTimingError as error:
                    name = f'B-{strategy}-r{rep}'
                    rejected = dst/'rejected'
                    rejected.mkdir(exist_ok=True)
                    archive = rejected/f'{name}-attempt{attempt}'
                    (dst/name).rename(archive)
                    cluster.save(archive/'rejected.json', {'reason': str(error)})
                    cluster.log(f'REJECT {name} attempt {attempt}: {error}')
                    if attempt == 3:
                        raise
                else:
                    results.append(row)
                    summarize(dst,results)
                    break
    print(dst,flush=True)

if __name__ == '__main__':
    main()
