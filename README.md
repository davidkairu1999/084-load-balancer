# Project 084 — Load Balancer

Flowbalancer is a bounded local HTTP reverse proxy with two independent synthetic upstream services. It routes healthy upstreams in round-robin order, removes failed services, re-admits recovered generations and returns an explicit 503 when none are available.

The fixed route set is GET/POST `/v1/echo` and GET `/v1/slow`. It does not accept destination URLs, queries, arbitrary paths, CONNECT, TRACE or WebSockets. Both directions remove hop-by-hop headers, including fields named by every received `Connection` header. Forwarding uses one selected upstream without retries.

## Verified authoring results

The final authoring release gate passed **57 tests**, Ruff lint/format, dependency consistency, hash-locked dependency auditing, source/wheel builds and clean installed-wheel verification. Measured coverage is **567/622 statements (91.16%)** and **147/178 branches (82.58%)**, combined **89.25%**. The audit queried **53 Python distributions with zero returned known findings** at run time. The final direct demonstration passed all nine checks in **12.229891 seconds**; the independently installed wheel repeated them in **4.228357 seconds**. Every recorded cleanup condition passed. These tiny demonstration timings are observations, not performance benchmarks.

Exact published-commit CI and shared portfolio/index checkpoints are recorded separately in the mission release evidence. Personal learning remains pending.

## Setup and checks

Python 3.12, macOS or Linux. Run from this independent repository:

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r requirements-dev.txt
.venv/bin/python -m pip install --no-deps --no-build-isolation -e .
.venv/bin/pytest
.venv/bin/ruff check .
.venv/bin/ruff format --check .
.venv/bin/python scripts/demo.py
```

The demonstration starts two actual upstream processes and one actual proxy, retains a JSON receipt in `evidence/runtime.json`, and stops all owned children/listeners. It verifies distribution, unchanged POST bytes, request/response header handling, a real slow request, service failure, natural health recovery and all-unavailable behavior. It retains partial failures and cleanup observations. Run it only when the local resource slot is free.

## Manual operation

Start upstreams in separate terminals:

```sh
.venv/bin/flowbalancer upstream --upstream-id upstream-a --port 18041
.venv/bin/flowbalancer upstream --upstream-id upstream-b --port 18042
```

Create `upstreams.json` in this directory:

```json
{"schema_version":1,"upstreams":[
  {"id":"upstream-a","url":"http://127.0.0.1:18041"},
  {"id":"upstream-b","url":"http://127.0.0.1:18042"}
]}
```

Start the proxy in a third terminal:

```sh
.venv/bin/flowbalancer proxy --upstreams upstreams.json --port 18040
curl http://127.0.0.1:18040/v1/echo
curl -H 'Content-Type: application/json' -d '{"message":"fictional sample"}' http://127.0.0.1:18040/v1/echo
curl http://127.0.0.1:18040/v1/slow
curl http://127.0.0.1:18040/stats
```

The slow route defaults to a one-second delay and intentionally exceeds the proxy's default 500 ms deadline. Stop only your three processes with Ctrl-C when finished. A timed-out POST has an unknown execution outcome; no exactly-once behavior is claimed.

## Limits

| Boundary | Default or fixed limit |
| --- | --- |
| Destinations | Exactly two allowlisted IPv4 loopback HTTP endpoints |
| Proxy admission | Eight active requests, no application queue |
| Request body / response body | 4 KiB / 16 KiB |
| Header fields / aggregate name-value bytes | 64 / 8 KiB |
| Individual header value | 2 KiB |
| Echo message | 512 UTF-8 bytes |
| Overall request deadline | 500 ms; startup range 50–2,000 ms |
| Health probe / interval | 200 ms / 200 ms |
| Connect timeout | At most 100 ms |

Deadlines include upload, forwarding and downstream send, with a separate bounded 50 ms error-response grace after expiration. Scheduling and cleanup overhead prevent a hard real-time guarantee. HTTPX environment proxies and redirects are disabled; request compression and compressed upstream responses are unsupported. Fresh transport headers such as Host and Content-Length are generated for the next hop.

This trusted local MVP has no authentication, TLS, public listener, arbitrary proxying, caching, persistence or automatic retry. Memory bounds describe application buffers and counts, not total process RSS. The least-connections routing comparison is reserved and **unimplemented**.

Read [architecture](docs/architecture.md), [verification](docs/verification.md), [learning guide](docs/learning-guide.md) and [project report](docs/project-report.md). Documentation review, personal walkthrough and independent practice remain pending.
