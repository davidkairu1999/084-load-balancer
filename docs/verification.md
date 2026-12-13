# Verification

## Focused software checks

The focused suite was run on macOS with Python 3.12.2 in the hash-locked project environment:

```sh
.venv/bin/pytest tests -q --tb=short --basetemp=.scratch/pytest-core \
  --cov=flowbalancer --cov-branch --cov-report=term-missing
.venv/bin/ruff check flowbalancer tests scripts/demo.py
.venv/bin/ruff format --check flowbalancer tests scripts/demo.py
```

The current observed result is **57 passed in 6.63 seconds**, with **89% combined statement/branch coverage**. Ruff passed. Tests cover round-robin/concurrent selection, health removal/recovery and stale-result fencing, admission conservation, duplicate Connection nomination removal, endpoint/file bounds, method/route/body restrictions, byte-preserving ASGI forwarding, oversized/compressed/redirect/server-error responses, slow drips, blocked sends, upload expiry, external cancellation, disconnect, owned FD checks, partial demo failure retention and hashes of truncated retained logs.

ASGI transports, controlled streams and test-only harness faults are software tests, not claims of separate-process runtime behavior. The real demo evidence below uses actual sockets and independent processes.

## First genuine local runtime

The first actual run is preserved byte-for-byte in [first-runtime.json](first-runtime.json). It passed all nine scenario assertions in **3.643635 seconds**. The initial proxy and upstreams had three distinct PIDs and generation IDs. Eight sequential echo requests alternated A/B. The real POST body SHA-256 matched the sent bytes; request and response Connection-nominated markers were absent while the intended end-to-end markers survived.

The actual slow request returned 504 after **0.504456 seconds**. Killing B led to automatic health removal and A-only service. Restarting B created a new PID/generation and natural re-admission; later requests reached both. Stopping both caused actual 503 `no_healthy_upstreams`. Final forwarded-request accounting was 19 received, 17 completed, one timeout, one no-healthy response and zero inflight.

All six cleanup observations were true: owned processes exited, listeners closed, log descriptors closed, HTTP client closed, cleanup attempts succeeded and temporary state was removed. The 6,831-byte stdout exactly matched the saved runtime receipt. Retained child logs include the hash of the bytes actually retained, original observed size and truncation flag.

This first receipt precedes final additional protocol-boundary tests and the admin-input/probe-serialization hardening. It is retained as a development observation rather than mislabeled as an unchanged-source release receipt. Final direct/installed-wheel and hosted CI results belong to the release workflow and must be read from their exact receipts.

## Release and installed-wheel verification

`scripts/demo.py` writes incremental FAIL-state observations before each scenario, then seals a PASS only after actual assertions and cleanup succeed. It uses guarded project-owned outputs and atomic writes. SIGINT/SIGTERM unwind exact owned child handles; children inherit the demo's process group so the outer verification wrapper can also contain them.

The parent release workflow runs dependency consistency/audit, build, source-archive checks, and `scripts/verify_wheel.py`. The latter installs the wheel and locked runtime dependencies in a fresh owned temporary environment, verifies import origin, and runs the same real three-process script with isolated imports outside the source cwd. Direct, installed and hosted runs remain distinct evidence. Do not infer publication, hosted CI or installed-package success from the earlier local receipt.

Elapsed timings are observations, not throughput benchmarks. No least-connections comparison, production reliability, complete memory isolation or exactly-once processing claim is made.

## Recorded authoring verification — 2026-12-12 (America/New_York)

The full quality runner passed Ruff lint and format, pytest, dependency consistency, hash-locked dependency audit, source/wheel builds, and a clean installed-wheel real runtime demonstration.

- Tests: 57 collected, 0 failures, 0 errors, 0 skipped.
- Statements: 567/622 (91.16%).
- Branches: 147/178 (82.58%).
- Combined coverage: 89.25%.
- Dependency audit: 53 distributions, 0 known findings at audit time.
- Direct actual runtime: PASS; 9 named scenario checks, reported separately from pytest cases.
- Clean installed wheel: real network/process demonstration passed from outside the source tree; temporary environment removed.
- Scoped cleanup: every recorded direct and installed-runtime cleanup condition passed.

Measurements: [quality.json](quality.json), [direct runtime](runtime.json), [installed runtime](installed-runtime.json), and [captured demonstration](demo.txt). The two runtime executions are repeated verification, not distinct feature or test-case counts. Their timings are measurements of a tiny synthetic demonstration, not throughput or scalability benchmarks.

This authoring evidence is distinct from Linux GitHub Actions. The batch release checkpoint records the matching published SHA and successful CI run. Source fingerprints cover program, tests, runtime scripts and dependency/CI configuration; report sealing happens afterward. The authoring archive hash describes the archive built during that gate, before these measured reports were sealed. CI builds the published documentation too. Dependency audit coverage does not constitute a complete native-library or infrastructure security assessment. Personal documentation review, code walkthrough and independent practice remain pending.
