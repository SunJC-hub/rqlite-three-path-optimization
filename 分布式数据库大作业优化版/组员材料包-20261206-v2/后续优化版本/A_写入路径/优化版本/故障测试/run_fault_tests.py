"""Fault injection for the final adaptive writer. Run as root in WSL Ubuntu."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import socket
import statistics
import subprocess
import tempfile
import time
import urllib.parse
import urllib.request
from datetime import datetime


HERE = Path(__file__).resolve().parent
SOURCE = HERE.parent / '代码' / 'rqadapt_build.go'
RQLITED = Path('/root/rqlite-course/bin/rqlited')
GO = Path('/usr/local/go/bin/go')
PORTS = [24001, 24003, 24005, 24007, 24009]
OFFERED = 100000


def log(message):
    print(f'[{time.strftime("%H:%M:%S")}] {message}', flush=True)


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding='utf-8')


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def request(port, path, body=None, timeout=3):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(f'http://127.0.0.1:{port}/{path}', data=data,
                                 headers={'Content-Type': 'application/json'})
    with urllib.request.urlopen(req, timeout=timeout) as response:
        contents = response.read()
    return json.loads(contents) if contents else {}


def local_query(port, sql):
    response = request(port, 'db/query?level=none&q=' + urllib.parse.quote(sql), timeout=30)
    result = response['results'][0]
    if response.get('error') or result.get('error'):
        raise RuntimeError(f'Query failed on {port}: {response}')
    return result.get('values', [])


def wait_until(predicate, label, timeout=30, interval=.1):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            value = predicate()
            if value:
                return value
        except (OSError, ValueError, KeyError, IndexError):
            pass
        time.sleep(interval)
    raise RuntimeError(f'Timeout: {label}')


def ready(port):
    with urllib.request.urlopen(f'http://127.0.0.1:{port}/readyz', timeout=.5) as response:
        return response.status == 200


def raft(port):
    return request(port, 'status', timeout=.8)['store']['raft']


def leader(excluded=None):
    for port in PORTS[:3]:
        if port == excluded:
            continue
        try:
            if raft(port)['state'].lower() == 'leader':
                return port
        except (OSError, ValueError, KeyError):
            pass
    return None


def caught_up():
    lp = leader()
    if not lp:
        return False
    index = raft(lp)['last_log_index']
    states = {port: request(port, 'status', timeout=2)['store'] for port in PORTS}
    if all(len(s['nodes']) == 5 and s['ready'] and s['raft']['applied_index'] >= index
           for s in states.values()):
        return {str(p): s['raft'] for p, s in states.items()}
    return False


def build(directory):
    """Only change workload and tag/audit each SQL; keep batching and HTTP logic intact."""
    original = SOURCE.read_text(encoding='utf-8-sig')
    code = original

    def replace_once(old, new):
        nonlocal code
        if code.count(old) != 1:
            raise RuntimeError('Final source changed; review instrumentation: ' + old[:80])
        code = code.replace(old, new, 1)

    old = 'func sendBatch(client *http.Client, addr string, rnd *rand.Rand, b int) bool {'
    replace_once(old, '''var faultIDs atomic.Int64
func sendBatch(client *http.Client, addr string, rnd *rand.Rand, b int) (ok bool) {
    first := faultIDs.Add(int64(b)) - int64(b) + 1
    defer func() { fmt.Printf("FAULT_BATCH %d %d %t\\n", first, b, ok) }()''')
    replace_once('rows = append(rows, []any{*flagWriteSQL, "adaptive"})',
                 'rows = append(rows, []any{*flagWriteSQL, fmt.Sprintf("fault-%d", first+int64(i))})')
    workload = re.search(r'\tspecs := \[\]phaseSpec\{[^\n]+\}', code)
    if not workload:
        raise RuntimeError('Workload declaration not found')
    phases = ', '.join('{"constant%d", %g, %g, 5000}' % (i+1, i*2.5, (i+1)*2.5)
                       for i in range(8))
    replace_once(workload.group(), '\tspecs := []phaseSpec{' + phases + '}')
    replace_once('\tstart := time.Now()\n\tvar arrived',
                 '\tstart := time.Now()\n\tfmt.Printf("FAULT_START %d\\n", start.UnixNano())\n\tvar arrived')
    build_dir = directory / 'build'
    build_dir.mkdir()
    archived_original = build_dir / 'rqadapt_original.go'
    shutil.copyfile(SOURCE, archived_original)
    test_source = build_dir / 'rqadapt_fault.go'
    test_source.write_text(code, encoding='utf-8')
    binary = build_dir / 'rqadapt_fault'
    subprocess.run([str(GO), 'build', '-o', str(binary), str(test_source)], check=True)
    save(directory / 'provenance.json', {
        'original_source_sha256': sha(archived_original), 'fault_source_sha256': sha(test_source),
        'binary_sha256': sha(binary), 'rqlited_sha256': sha(RQLITED),
        'instrumentation': '20s constant 5000 SQL/s; unique v per SQL, audit batch result, start marker. '
                           'Adaptive controller, transaction, HTTP submission and error handling unchanged.',
        'go_version': subprocess.check_output([str(GO), 'version'], text=True).strip(),
        'rqlited_version': subprocess.check_output([str(RQLITED), '-version'], text=True,
                                                   stderr=subprocess.STDOUT).strip(),
        'uname': subprocess.check_output(['uname', '-a'], text=True).strip(),
        'cpus': os.cpu_count(), 'mount': subprocess.check_output(['findmnt', '/data'], text=True),
    })
    return binary


class Cluster:
    def __init__(self, directory, root):
        self.directory = directory
        self.root = root
        self.nodes = {}

    def start(self, index, restart=False):
        port = PORTS[index]
        args = [str(RQLITED), '-node-id', str(index+1), '-http-addr', f'127.0.0.1:{port}',
                '-raft-addr', f'127.0.0.1:{port+1}', '-http-pprof', '-raft-snap', '1000000000',
                '-raft-snap-wal-size', '0']
        if index and not restart:
            args += ['-join', f'127.0.0.1:{PORTS[0]+1}']
        if index >= 3:
            args += ['-raft-non-voter']
        args.append(str(self.root / f'node.{index+1}'))
        logfile = (self.directory / f'node{index+1}.log').open('ab')
        process = subprocess.Popen(args, stdout=logfile, stderr=subprocess.STDOUT)
        self.nodes[index] = (process, logfile)
        return process.pid

    def setup(self):
        for index, port in enumerate(PORTS):
            self.start(index)
            wait_until(lambda: request(port, 'status', timeout=.5), f'node {index+1} status')
        wait_until(caught_up, 'initial cluster catchup', timeout=45)
        lp = leader()
        if lp != PORTS[0]:
            raise RuntimeError(f'Unexpected initial leader {lp}')
        schema = request(lp, 'db/execute', ['CREATE TABLE smoke(id INTEGER PRIMARY KEY, v TEXT)'])
        if schema.get('error') or any(x.get('error') for x in schema['results']):
            raise RuntimeError(f'Schema failed: {schema}')
        wait_until(caught_up, 'initial schema catchup')
        save(self.directory / 'initial-state.json', {'leader': lp, 'raft': caught_up()})

    def terminate(self, index, hard=False):
        process, logfile = self.nodes.pop(index)
        pid = process.pid
        if process.poll() is None:
            process.kill() if hard else process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()
        logfile.close()
        if hard and process.returncode != -9:
            raise RuntimeError(f'Expected SIGKILL, got {process.returncode}')
        return pid

    def stop(self):
        for index in list(self.nodes):
            self.terminate(index)


def read_start(logfile, writer):
    with logfile.open(encoding='utf-8') as f:
        first = f.readline().strip()
    if first.startswith('FAULT_START '):
        return int(first.split()[1])
    if writer.poll() is not None:
        raise RuntimeError('Writer exited before start')
    return None


def reconcile(directory, workload):
    offered = set()
    acknowledged = set()
    failed = set()
    with (directory / 'writer.log').open(encoding='utf-8') as f:
        for line in f:
            if not line.startswith('FAULT_BATCH '):
                continue
            _, first, count, ok = line.split()
            ids = set(range(int(first), int(first)+int(count)))
            if offered & ids:
                raise RuntimeError('Duplicate client audit IDs')
            offered.update(ids)
            (acknowledged if ok == 'true' else failed).update(ids)
    audit_ok = (offered == set(range(1, OFFERED+1)) and len(acknowledged) == workload['acknowledged_statements']
                and len(failed) == workload['error_statements'] and workload['offered_statements'] == OFFERED)
    with (directory / 'batches.csv').open() as f:
        batches = list(csv.DictReader(f))
    audit_ok = audit_ok and sum(int(b['batch']) for b in batches if b['ok'] == 'true') == len(acknowledged)
    audit_ok = audit_ok and sum(int(b['batch']) for b in batches if b['ok'] == 'false') == len(failed)
    save(directory / 'client-audit.json', {'offered': len(offered), 'acknowledged': len(acknowledged),
                                          'failed': len(failed), 'audit_matches_summary': audit_ok})
    nodes = {}
    reference = None
    for port in PORTS:
        rows = local_query(port, 'SELECT v FROM smoke ORDER BY id')
        ids = [int(row[0].removeprefix('fault-')) for row in rows]
        actual = set(ids)
        if reference is None:
            reference = ids
            (directory / 'stored-ids.txt').write_text('\n'.join(map(str, ids))+'\n', encoding='utf-8')
        integrity = local_query(port, 'PRAGMA integrity_check')
        missing = acknowledged - actual
        extra = actual - acknowledged
        unknown = actual - offered
        nodes[str(port)] = {
            'rows': len(ids), 'distinct_ids': len(actual), 'duplicate_ids': len(ids)-len(actual),
            'missing_acknowledged': len(missing), 'present_but_unacknowledged': len(extra),
            'unexpected_ids': len(unknown), 'same_ordered_ids_as_node1': ids == reference,
            'ordered_ids_sha256': hashlib.sha256((','.join(map(str, ids))).encode()).hexdigest(),
            'integrity_check': integrity,
            'missing_ids_sample': sorted(missing)[:100], 'unexpected_ids_sample': sorted(unknown)[:100],
        }
    valid = audit_ok and all(n['duplicate_ids'] == n['missing_acknowledged'] == n['unexpected_ids'] == 0
                            and n['same_ordered_ids_as_node1'] and n['integrity_check'] == [['ok']]
                            for n in nodes.values())
    result = {'valid': valid, 'client_audit_matches': audit_ok, 'nodes': nodes}
    save(directory / 'verification.json', result)
    return result, batches


def run_case(directory, binary, root, scenario, rep):
    label = f'{scenario}-r{rep}'
    case = directory / label
    case.mkdir()
    db_root = root / label
    db_root.mkdir()
    cluster = Cluster(case, db_root)
    writer = None
    try:
        log(f'START {label}')
        cluster.setup()
        args = [str(binary), '-workload', 'dynamic', '-addr', f'127.0.0.1:{PORTS[0]}',
                '-concurrency', '8', '-target-p99', '100ms', '-min-batch', '8', '-max-batch', '128',
                '-initial-batch', '128', '-flush-after', '25ms', '-feedback=true', '-transaction=true',
                '-time-scale', '1', '-label', label, '-csv', str(case/'batches.csv'),
                '-summary', str(case/'summary.json')]
        save(case/'command.json', args)
        logfile = case/'writer.log'
        with logfile.open('w', encoding='utf-8') as writer_log:
            writer = subprocess.Popen(args, stdout=writer_log, stderr=subprocess.STDOUT)
            start_ns = wait_until(lambda: read_start(logfile, writer), 'writer start', interval=.01)
            time.sleep(max(0, (start_ns+5_000_000_000-time.time_ns())/1e9))
            victim = 0 if scenario == 'leader-kill' else 1
            initial_leader = leader()
            if initial_leader != PORTS[0] or writer.poll() is not None:
                raise RuntimeError('Fault preconditions failed')
            killed = time.monotonic()
            killed_s = (time.time_ns()-start_ns)/1e9
            old_pid = cluster.terminate(victim, hard=True)
            log(f'{label}: SIGKILL node{victim+1} at {killed_s:.3f}s')
            if victim == 0:
                new_leader = wait_until(lambda: leader(excluded=PORTS[0]), 'new Leader', timeout=25, interval=.05)
                failover_ms = round((time.monotonic()-killed)*1000, 2)
            else:
                new_leader = leader()
                failover_ms = None
            time.sleep(.5)
            restart_time = time.monotonic()
            new_pid = cluster.start(victim, restart=True)
            wait_until(lambda: ready(PORTS[victim]), 'restarted node ready', timeout=30, interval=.05)
            rto_ms = round((time.monotonic()-restart_time)*1000, 2)
            ready_s = (time.time_ns()-start_ns)/1e9
            fault = {'victim_node': victim+1, 'signal': 'SIGKILL', 'old_pid': old_pid, 'new_pid': new_pid,
                     'killed_s': killed_s, 'ready_s': ready_s, 'initial_leader': initial_leader,
                     'new_leader': new_leader, 'failover_ms': failover_ms, 'restart_ready_ms': rto_ms}
            save(case/'fault.json', fault)
            if writer.wait(timeout=130):
                raise RuntimeError('Writer failed; see writer.log')
        workload = json.loads((case/'summary.json').read_text())
        save(case/'final-raft-state.json', wait_until(caught_up, 'all nodes caught up', timeout=60))
        verification, batches = reconcile(case, workload)
        after = sum(int(b['batch']) for b in batches if b['ok'] == 'true' and float(b['start_s']) >= ready_s)
        before = sum(int(b['batch']) for b in batches if b['ok'] == 'true' and float(b['end_s']) < killed_s)
        first = verification['nodes'][str(PORTS[0])]
        expected_leader = new_leader in PORTS[1:3] if victim == 0 else new_leader == PORTS[0]
        valid = verification['valid'] and before > 0 and after > 0 and 4.8 <= killed_s <= 5.3 and expected_leader
        row = {'scenario': scenario, 'rep': rep, 'offered_sql': workload['offered_statements'],
               'ack_sql': workload['acknowledged_statements'], 'error_sql': workload['error_statements'],
               'error_pct': round(100*workload['error_statements']/OFFERED, 4),
               'stored_rows': first['rows'], 'missing_ack': first['missing_acknowledged'],
               'unacknowledged_present': first['present_but_unacknowledged'], 'duplicates': first['duplicate_ids'],
               'ack_before_fault': before, 'ack_after_ready': after, 'failover_ms': failover_ms,
               'restart_ready_ms': rto_ms, 'fault_at_s': round(killed_s, 4), 'ready_at_s': round(ready_s, 4),
               'leader_after_fault': new_leader, 'all_nodes_verified': verification['valid'],
               'valid': valid}
        save(case/'result.json', row)
        log(f'DONE {label}: valid={row["valid"]}, ack={row["ack_sql"]}, errors={row["error_sql"]}, '
            f'missing={row["missing_ack"]}, duplicates={row["duplicates"]}, restart={rto_ms:.2f}ms')
        return row
    finally:
        if writer is not None and writer.poll() is None:
            writer.kill()
            writer.wait()
        cluster.stop()
        # Only delete the exact temporary DB directory created for this test.
        if db_root.parent == root and db_root.exists():
            shutil.rmtree(db_root)


def summarize(directory, rows):
    if not rows:
        return
    with (directory/'逐轮.csv').open('w', newline='', encoding='utf-8-sig') as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    groups = {}
    for scenario in ('leader-kill', 'follower-kill'):
        subset = [r for r in rows if r['scenario'] == scenario]
        if subset:
            groups[scenario] = {'runs': len(subset), 'valid_runs': sum(r['valid'] for r in subset),
                                **{key: statistics.median(r[key] for r in subset if r[key] is not None)
                                   for key in ('ack_sql', 'error_sql', 'error_pct', 'stored_rows', 'missing_ack',
                                               'unacknowledged_present', 'duplicates', 'ack_after_ready',
                                               'restart_ready_ms', 'failover_ms')
                                   if any(r[key] is not None for r in subset)}}
    save(directory/'汇总.json', groups)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--reps', type=int, default=5)
    args = parser.parse_args()
    if args.reps < 1:
        parser.error('reps must be positive')
    if not os.path.ismount('/data') or subprocess.check_output(['findmnt','-n','-o','LABEL','/data'], text=True).strip() != 'rqlite-data':
        raise RuntimeError('Mount the rqlite-data SSD at /data first')
    if shutil.disk_usage('/data').free < 1_000_000_000:
        raise RuntimeError('Less than 1 GB available on the data disk')
    for port in PORTS + [p+1 for p in PORTS]:
        with socket.socket() as s:
            s.settimeout(.2)
            if s.connect_ex(('127.0.0.1', port)) == 0:
                raise RuntimeError(f'Port in use: {port}')
    directory = HERE/'结果'/datetime.now().strftime('%Y%m%d-%H%M%S-%f')
    directory.mkdir(parents=True)
    log(f'OUTPUT {directory}')
    binary = build(directory)
    rows = []
    with tempfile.TemporaryDirectory(prefix='rqlite-a-fault-', dir='/data') as root:
        try:
            for rep in range(1, args.reps+1):
                order = ('leader-kill', 'follower-kill') if rep % 2 else ('follower-kill', 'leader-kill')
                for scenario in order:
                    rows.append(run_case(directory, binary, Path(root), scenario, rep))
                    summarize(directory, rows)
        finally:
            summarize(directory, rows)
    log(f'COMPLETED {len(rows)} runs, {sum(r["valid"] for r in rows)} valid. {directory}')
    if len(rows) != args.reps*2 or not all(r['valid'] for r in rows):
        raise SystemExit(1)


if __name__ == '__main__':
    main()
