# Project 084 report — Load Balancer

## Implemented application

Flowbalancer provides a narrow local reverse proxy with two independent synthetic HTTP services. Its fixed allowlist and route set prevent arbitrary destination forwarding. It selects healthy services in round-robin order, removes failed services and re-admits recovered process generations. Requests have bounded admission, bodies, headers and an overall deadline; unavailable targets produce explicit errors.

Both request and response paths remove hop-by-hop fields and Connection-nominated headers. POST bytes are forwarded unchanged. The proxy closes owned HTTP operations and releases admission on cancellation, disconnect, timeout and error. Coherent counters distinguish completed requests, rejection, overload, lack of healthy services and operational failures.

## Observed evidence

The final authoring release gate passed **57 tests**, Ruff lint/format, dependency consistency, hash-locked dependency auditing, source/wheel builds and clean installed-wheel verification. Measured coverage is **567/622 statements (91.16%)** and **147/178 branches (82.58%)**, combined **89.25%**. The audit queried **53 Python distributions with zero returned known findings** at run time. The final direct demonstration passed all nine checks in **12.229891 seconds**; the independently installed wheel repeated them in **4.228357 seconds**. Every recorded cleanup condition passed. These tiny demonstration timings are observations, not performance benchmarks.

The initial development receipt is separately preserved in `first-runtime.json`; it is not the final-source receipt. See [verification](verification.md), [final direct runtime](runtime.json), [installed runtime](installed-runtime.json) and [quality measurements](quality.json). Exact published-commit Linux CI and shared publication are recorded by the mission checkpoint after they occur.

## Engineering decisions and limits

Fixed endpoints and an intentionally small HTTP surface keep this one-day project reviewable. Epoch checks prevent stale asynchronous health/request results from overwriting newer state. The proxy buffers bounded upstream responses before committing downstream headers and applies an absolute operation deadline alongside connection timeouts.

The base implementation has no public network listener, TLS, authentication, persistent routing state, caching, request retry or exactly-once guarantee. A timed-out POST may already have executed. Health checks establish current responsiveness rather than comprehensive application correctness. Buffer/count limits do not constitute a full process-memory sandbox.

## Résumé evidence wording

The verified local implementation supports this draft wording: “Built and verified a local reverse proxy across two independent HTTP services with round-robin routing, health-based removal/recovery, bounded deadlines and bidirectional hop-by-hop header sanitization.” Attach actual runtime, automated-check and publication receipts. Do not claim least-connections routing, a production-scale benchmark or personal mastery.

## Learning status

Documentation review: pending. Personal code walkthrough: pending. Independent change: pending. The reserved least-connections algorithm and deterministic comparison remain unimplemented. Use **Implemented** after successful verification and publication; **Completed** requires the learner's genuinely verified review, walkthrough and independent implementation.
