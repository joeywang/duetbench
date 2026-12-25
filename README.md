# DuetBench

Replay one ordered trace against two PostgreSQL databases. Check that results agree before interpreting paired latency differences. This is an offline comparator, not a live proxy or a traffic recorder.

## Quick start

Python 3.10+ in a fresh virtual environment:

```sh
python -m pip install .
python -m unittest -v
# Optional Linux smoke test: installed PG 18 and 19 under /usr/lib/postgresql
python integration.py
# Use two private libpq service profiles with dedicated read-only logins
export DUET_BASELINE=service=bench_a DUET_CANDIDATE=service=bench_b
duetbench templates.json trace.json
```

The sample only echoes integers. Replace it with reviewed parameterized SELECTs against two isolated copies of one sanitized snapshot. Map each operation name to one trusted query using psycopg `%s` binds. Each trace event has a unique integer `id`, nondecreasing `offset_ms` from start, `operation` and positional `args`. Keep real traces and service files out of Git. Use neutral operation names: names appear in reports. Database logs may also record inputs.

## Experiment design

Match resource limits, indexes, statistics, locale, time zone, settings and network paths. Compare direct connections first. Run a separate warm-up, then repeat the measured trace. Collect CPU, memory and I/O externally over the same windows. Change one variable at a time.

Each target has one sequential session with the same planned schedule. Slow responses can delay subsequent requests: inspect dispatch lag before comparing. This does not reproduce multi-session concurrency. For matched pairs, p50/p95/p99 are nearest-rank milliseconds; negative candidate-minus-baseline means faster candidate. Time covers query execution and transfer, not transaction setup, rollback or result comparison. Tiny samples verify plumbing, not performance.

Results are compared in order by a digest of wire values, not SQL type identity. Use a unique ORDER BY and deterministic expressions. Investigate all mismatches and errors; successful pairs alone may hide regressions. Exit 0 for parity, 1 for differences or query errors, 2 for aborted runs.

## Safety

Only use trusted templates and isolated targets. Use dedicated non-owner roles with SELECT only, no privileged memberships or unsafe functions. Superusers are rejected. Each query runs in a read-only transaction with rollback, 2 s statement and 250 ms lock timeout. These checks are not a sandbox: functions can have external effects. Restrict egress and use small bounded results; results are buffered. Verify targets yourself: distinct connection strings can alias one database.

## Rails sampling (optional)

In an isolated Rails process with ActiveSupport notifications loaded, require `sampler.rb` and `json`. Start once before exercising the app and stop before export:

```ruby
sampler = DuetSampler.new(sql: { 'SELECT ?' => ['lookup', [5]] },
  routes: { ['HomeController', 'index'] => 'home' }, limit: 1000).start
# Exercise reviewed reads here; use the exact SQL notification string as the key.
sampler.stop
File.write('sample.json', JSON.generate(sampler.trace(:sql)))
File.write('requests.json', JSON.generate(sampler.trace(:web)))
```

Each stream is capped separately. Only reviewed operation names and fixed synthetic arguments are replayed, not captured binds, headers or URLs. The sample preserves the operation mix and relative timing, not user-specific input. Keep local configuration private.

## HTTP mirroring by offline replay

Start two isolated test apps on distinct loopback ports, then run:

```sh
duetbench-web routes.json web-trace.json --baseline-port 3000 --candidate-port 3001
```

Replace web-trace.json with requests.json for the Rails sample. Map each operation to a reviewed literal GET path. No query strings, redirects, authentication or request bodies. Both lanes replay the same schedule independently; check lag before comparing latency. Successful responses must match status and exact body bytes; dynamic timestamps can cause mismatches. Non-2xx responses count as errors. Limit: 1 MiB per response and a 2 second socket timeout. GET can still cause writes: disable jobs, mail and external integrations and isolate storage. This is not a live reverse proxy.

Run `python -m unittest` and `ruby test_sampler.rb` (requires ActiveSupport) for local tests.

### Sampler coverage

`sampler.stats(:sql)` and `sampler.stats(:web)` return independent, thread-safe counts: `captured` is the number retained and `dropped` counts eligible events beyond the stream limit. Filtered events do not count. A nonzero drop count means the trace omits later events; shorten the capture window before comparing results. No payloads are returned.
