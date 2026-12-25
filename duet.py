"""Replay a trusted, ordered trace against two PostgreSQL targets."""
from queue import Empty, Full, Queue
from threading import Event
import argparse
import hashlib
import json
import math
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from threading import Barrier

import psycopg


def validate(templates, events):
    if not isinstance(templates, dict) or not isinstance(events, list) or not events:
        raise ValueError('missing workload')
    for name, sql in templates.items():
        if (not re.fullmatch(r'[a-zA-Z][\w.-]{0,63}', name) or
                not re.match(r'(?i)^\s*select\b', sql) or
                re.search(r'(?i);|--|/\*|\binto\b', sql)):
            raise ValueError('expected a reviewed SELECT')
    seen = set()
    last = 0
    for e in events:
        if (set(e) != {'id', 'operation', 'args', 'offset_ms'} or
                type(e['id']) is not int or e['id'] in seen or
                type(e['offset_ms']) is not int or not last <= e['offset_ms'] <= 86400000 or
                e['operation'] not in templates or not isinstance(e['args'], list)):
            raise ValueError('invalid trace')
        seen.add(e['id'])
        last = e['offset_ms']


def stats(values):
    ordered = sorted(values)
    return {f'p{p}': round(ordered[math.ceil(len(ordered)*p/100)-1], 4)
            for p in (50, 95, 99)} if ordered else None


def fingerprint(result):
    # Compare ordered text cells without decoding or exporting row contents.
    h = hashlib.sha256()
    h.update(f'{result.ntuples}:{result.nfields}:'.encode())
    for i in range(result.ntuples):
        for j in range(result.nfields):
            value = result.get_value(i, j)
            if value is None:
                h.update(b'N')
            else:
                h.update(b'V' + len(value).to_bytes(8, 'big'))
                h.update(value)
    return h.digest()


def sample(db, templates, e, due):
    db.execute('BEGIN READ ONLY')
    try:
        db.execute("SET LOCAL statement_timeout = '2s'")
        db.execute("SET LOCAL lock_timeout = '250ms'")
        start = time.monotonic()
        try:
            cur = db.execute(templates[e['operation']], e['args'], prepare=True)
            elapsed = (time.monotonic()-start)*1000
            digest = fingerprint(cur.pgresult)
        except psycopg.Error:
            elapsed = digest = None
        return elapsed, digest, (start-due)*1000
    finally:
        db.execute('ROLLBACK')


def paired(templates, events, db_pairs, depth):
    jobs = Queue(maxsize=depth)
    done = Event()

    def consume(pair):
        results = []
        with ThreadPoolExecutor(max_workers=2) as pool:
            while not done.is_set() or not jobs.empty():
                try:
                    event, due = jobs.get(timeout=0.05)
                except Empty:
                    continue
                futures = [pool.submit(sample, db, templates, event, due) for db in pair]
                results.append((event, *(f.result() for f in futures)))
        return results

    dropped = 0
    with ThreadPoolExecutor(max_workers=len(db_pairs)) as pool:
        workers = [pool.submit(consume, pair) for pair in db_pairs]
        start = time.monotonic()
        try:
            for event in events:
                due = start + event['offset_ms'] / 1000
                time.sleep(max(0, due - time.monotonic()))
                try:
                    jobs.put_nowait((event, due))
                except Full:
                    dropped += 1
        finally:
            done.set()
        rows = [row for worker in workers for row in worker.result()]
    admitted, left, right = zip(*rows) if rows else ([], [], [])
    return {'dropped_pairs': dropped, **summarize(admitted, left, right)}


def lane(db, templates, events, gate, clock):
    gate.wait(timeout=5)
    samples = []
    for e in events:
        due = clock[0] + e['offset_ms']/1000
        time.sleep(max(0, due-time.monotonic()))
        samples.append(sample(db, templates, e, due))
    return samples


def compare(templates, events, dsns, depth=None, workers=1):
    if not 1 <= workers <= 8 or (depth is None and workers != 1) or (depth is not None and not 1 <= depth <= 10000):
        raise ValueError("invalid replay limits")
    validate(templates, events)
    if len(dsns) != 2 or not all(s.strip() for s in dsns) or dsns[0] == dsns[1]:
        raise ValueError('two distinct DSNs required')
    clock = []
    gate = Barrier(2, action=lambda: clock.append(time.monotonic()+0.05))
    with ExitStack() as stack:
        dbs = [stack.enter_context(psycopg.connect(s, autocommit=True,
               connect_timeout=5, application_name='duetbench')) for _ in range(workers) for s in dsns]
        for db in dbs:
            if db.execute('SHOW is_superuser').fetchone()[0] != 'off':
                raise ValueError('refusing privileged role')
        versions = [db.info.server_version for db in dbs[:2]]
        if depth is not None:
            pairs = list(zip(dbs[::2], dbs[1::2]))
            return {"server_versions": versions, **paired(templates, events, pairs, depth)}
        with ThreadPoolExecutor(max_workers=2) as pool:
            jobs = [pool.submit(lane, db, templates, events, gate, clock) for db in dbs]
            left, right = [job.result() for job in jobs]
    return {"server_versions": versions, **summarize(events, left, right)}


def summarize(events, left, right):
    groups = {}
    for e, a, b in zip(events, left, right, strict=True):
        groups.setdefault(e['operation'], []).append((a, b))
    report = {}
    for name, pairs in groups.items():
        good = [(a,b) for a,b in pairs if a[1] is not None and a[1] == b[1]]
        entry = {'pairs': len(pairs), 'matched': len(good),
                 'different': sum(None not in (a[1],b[1]) and a[1] != b[1] for a,b in pairs),
                 'candidate_minus_baseline_ms': stats([b[0]-a[0] for a,b in good])}
        for i, label in enumerate(('baseline', 'candidate')):
            entry[label] = {'errors': sum(p[i][1] is None for p in pairs),
                            'latency_ms': stats([p[i][0] for p in good]),
                            'dispatch_lag_ms': stats([p[i][2] for p in pairs])}
        report[name] = entry
    return {'operations': report}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('templates', type=Path)
    parser.add_argument('trace', type=Path)
    parser.add_argument('--queue-depth', type=int)
    parser.add_argument('--workers', type=int, default=1)
    args = parser.parse_args()
    try:
        report = compare(json.loads(args.templates.read_text()), json.loads(args.trace.read_text()),
                         [os.environ['DUET_BASELINE'], os.environ['DUET_CANDIDATE']], args.queue_depth, args.workers)
    except Exception as exc:
        print('Replay aborted:', type(exc).__name__, file=sys.stderr)
        return 2
    print(json.dumps(report, indent=2))
    return int(bool(report.get('dropped_pairs')) or any(g['matched'] != g['pairs'] for g in report['operations'].values()))


if __name__ == '__main__':
    sys.exit(main())