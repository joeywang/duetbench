"""Offline paired GET replay against two isolated loopback services."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
from http.client import HTTPConnection, HTTPException
import json
from pathlib import Path
import re
import time

from duet import summarize, validate

LIMIT = 1024 * 1024


def lane(routes, events, port, start):
    samples = []
    for event in events:
        due = start + event['offset_ms'] / 1000
        time.sleep(max(0, due - time.monotonic()))
        client = HTTPConnection('127.0.0.1', port, timeout=2)
        digest = None
        sent = time.monotonic()
        try:
            client.request('GET', routes[event['operation']])
            with client.getresponse() as response:
                size = response.length
                body = response.read(LIMIT + 1)
                elapsed = time.monotonic() - sent
                if (200 <= response.status < 300 and len(body) <= LIMIT
                        and size in (None, len(body))):
                    digest = (response.status, hashlib.sha256(body).digest())
        except (HTTPException, OSError, ValueError):
            elapsed = time.monotonic() - sent
        finally:
            client.close()
        samples.append((elapsed * 1000, digest, (sent - due) * 1000))
    return samples


def compare(routes, events, baseline, candidate):
    ports = (baseline, candidate)
    if baseline == candidate or not all(type(p) is int and 0 < p <= 65535 for p in ports):
        raise ValueError('Expected distinct ports')
    for path in routes.values():
        if not re.fullmatch(r'/(?:[A-Za-z0-9_-]+/)*[A-Za-z0-9_-]*', path):
            raise ValueError('Invalid literal path')
    validate({name: 'SELECT 1' for name in routes}, events)
    if any(event.get('args', []) != [] for event in events):
        raise ValueError('GET arguments not supported')
    with ThreadPoolExecutor(max_workers=2) as pool:
        start = time.monotonic() + 0.05
        jobs = [pool.submit(lane, routes, events, port, start) for port in ports]
        return summarize(events, *(job.result() for job in jobs))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('routes', type=Path)
    parser.add_argument('trace', type=Path)
    for side in ('baseline', 'candidate'):
        parser.add_argument('--' + side + '-port', type=int, required=True)
    args = parser.parse_args()
    try:
        result = compare(json.loads(args.routes.read_text()), json.loads(args.trace.read_text()),
                         args.baseline_port, args.candidate_port)
    except Exception:
        parser.error('Replay aborted; check inputs and local services')
    print(json.dumps(result, indent=2))
    return int(any(row['matched'] != row['pairs'] for row in result['operations'].values()))


if __name__ == '__main__':
    raise SystemExit(main())
