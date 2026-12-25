"""Replay a trusted, ordered trace against two PostgreSQL targets."""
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


def lane(db, templates, events, gate, clock):
    gate.wait(timeout=5)
    samples = []
    for e in events:
        due = clock[0] + e['offset_ms']/1000
        time.sleep(max(0, due-time.monotonic()))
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
            samples.append((elapsed, digest, (start-due)*1000))
        finally:
            db.execute('ROLLBACK')
    return samples


def compare(templates, events, dsns):
    validate(templates, events)
    if len(dsns) != 2 or not all(s.strip() for s in dsns) or dsns[0] == dsns[1]:
        raise ValueError('two distinct DSNs required')
    clock = []
    gate = Barrier(2, action=lambda: clock.append(time.monotonic()+0.05))
    with ExitStack() as stack:
        dbs = [stack.enter_context(psycopg.connect(s, autocommit=True,
               connect_timeout=5, application_name='duetbench')) for s in dsns]
        for db in dbs:
            if db.execute('SHOW is_superuser').fetchone()[0] != 'off':
                raise ValueError('refusing privileged role')
        versions = [db.info.server_version for db in dbs]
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
    args = parser.parse_args()
    try:
        report = compare(json.loads(args.templates.read_text()), json.loads(args.trace.read_text()),
                         [os.environ['DUET_BASELINE'], os.environ['DUET_CANDIDATE']])
    except Exception as exc:
        print('Replay aborted:', type(exc).__name__, file=sys.stderr)
        return 2
    print(json.dumps(report, indent=2))
    return int(any(g['matched'] != g['pairs'] for g in report['operations'].values()))


if __name__ == '__main__':
    sys.exit(main())