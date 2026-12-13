# Architecture

## Process boundaries and fixed routing

Two separate `flowbalancer upstream` processes provide synthetic HTTP services. A third `flowbalancer proxy` process owns the health view, round-robin cursor and request counters. They communicate using real IPv4 loopback HTTP; no shared dictionaries or in-process calls are used by the demonstration.

The manifest contains exactly `upstream-a` and `upstream-b`, each with a distinct explicit `http://127.0.0.1:PORT` endpoint. It is a bounded, validated configuration file. Credentials, external hosts, paths, query strings, fragments, duplicate JSON keys and extra fields are rejected. Single-link regular-file checks precede a bounded read, with inode verification after opening. Public membership properties expose a defensive read-only map. Request content cannot choose a destination. The CLI rejects a proxy listener that points to itself.

```mermaid
flowchart LR
    C[Local HTTP client] --> P[Proxy admission and header boundary]
    P --> R[Round-robin among healthy IDs]
    R --> A[Independent upstream A]
    R --> B[Independent upstream B]
    H[Bounded health monitor] --> A
    H --> B
    H --> R
```

Only GET/POST `/v1/echo` and GET `/v1/slow` are forwarded. Queries, arbitrary paths, GET bodies and other methods are rejected before selection. The echo service accepts a strict JSON message of at most 512 UTF-8 bytes. Its response contains actual process identity, the received-body SHA-256 and a small synthetic header-observation set. The slow route has a bounded startup-configured delay, independent of health responses.

## Selection and health transitions

The cursor traverses the fixed sorted IDs. Each selection advances it once, choosing the next healthy upstream. Probes and administrative requests do not advance it. Concurrent requests serialize only their short selection/state operations; network work never occurs under the state lock. A synchronous reentrant lock protects the fixed in-memory data, and async locks prevent overlapping probes for the same upstream.

Every upstream begins unhealthy. Initial and periodic probes require HTTP 200, a bounded strict JSON health body, the matching fixed ID, a valid generation ID and positive PID. Failures remove it. A later successful probe re-admits it, including after a new process generation starts. One monitor probes only the two configured endpoints, under individual deadlines. Shutdown cancels and awaits that task and closes its HTTP client.

Epoch tokens fence asynchronous results. A probe started before a newer request failure cannot undo that failure. A delayed request failure from an older epoch cannot remove a newer healthy generation. Probe counters include observed attempts, even if an epoch check discards their stale state update. Successful health checks do not prove that every application route will meet its deadline; a slow route can time out while health stays responsive.

An upstream transport, protocol or operation-deadline failure removes the selected service. No automatic retry occurs, including for POST. Client cancellation increments an interrupted-forward result but does not by itself mark a service unhealthy. A separate current-epoch invalidation records an actual overall forwarding timeout.

## Header boundary and body forwarding

The proxy validates raw header pairs before forwarding. It parses all `Connection` field lines and comma-separated options without case sensitivity, removes the nominated fields, and removes the original Connection fields. Known connection-specific fields are also stripped in both directions: Keep-Alive, Proxy-Connection, Proxy-Authenticate, Proxy-Authorization, TE, Trailer, Transfer-Encoding and Upgrade. This follows the removal rule in [RFC 9110 section 7.6.1](https://www.rfc-editor.org/rfc/rfc9110.html#section-7.6.1).

Duplicate end-to-end fields remain separate. Invalid header names/control bytes, invalid Connection tokens or excessive field counts/bytes are rejected. Incoming Host is replaced for the selected endpoint. Spoofed Forwarded/X-Forwarded fields are removed. Content-Length is recomputed from the buffered bytes; Via is replaced with the proxy's own bounded identity. HTTPX may generate its own connection-control fields for its new connection; those are distinct from forwarding the client's fields.

The request body is forwarded unchanged after its byte bound is checked. Response bytes are fully buffered under a cap before downstream headers begin, so oversized or invalid responses cannot become partial successful proxy responses. HTTPX redirects and environment proxies are disabled. Request compression and compressed upstream responses are rejected; the outgoing client requests identity encoding. Upstream redirects and 5xx responses become a bounded 502 instead of allowing external redirection or a fabricated success. Valid upstream 4xx application responses can pass through without removing the service.

The demonstration's echo upstream deliberately emits a Connection-nominated response header and a separate end-to-end marker. Requests carry corresponding synthetic markers. This allows actual HTTP verification of both directions, alongside byte-preserving POST forwarding.

## Admission, deadlines and cleanup

At most eight proxy requests are admitted; there is no application wait queue. Further requests receive 503 `proxy_busy`. The proxy returns 503 `no_healthy_upstreams` when the health view offers no target, without attempting another destination. Each admitted request is released exactly once in a finally block, including validation, upload failure, cancellation and send timeout.

One absolute monotonic deadline begins at ASGI admission and covers upload, selection, upstream connection/read, bounded response collection and downstream send. The default is 500 ms; startup configuration permits 50–2,000 ms. Connection timeout is at most 100 ms. Health probes have their own default 200 ms deadline and 200 ms polling interval. A timeout before upload finishes produces 408; forwarding timeout produces 504. A bounded 50 ms error-response grace allows an informative error after expiry. After headers have begun, the status cannot change and a blocked send is closed instead. Scheduling and cleanup add ordinary overhead; these are not hard real-time guarantees.

Disconnect monitoring races the forwarding operation and cancels/awaits owned waiter tasks. Slow raw-body drips and empty request frames cannot indefinitely postpone the deadline. Admin `/health` and `/stats` requests also have method/header/body/deadline guards, without entering forwarded-request counters.

The CLI validates a duplicate of an explicitly inherited loopback stream socket, calling `listen` instead of relying on the nonportable SO_ACCEPTCONN option. It does not close the caller's original descriptor. Uvicorn uses one asyncio/h11 worker, no WebSockets, bounded concurrency/backlog/incomplete-header size, two-second keepalive and three-second graceful shutdown.

## Resource bounds and counters

The proxy caps incoming bodies at 4 KiB and upstream bodies at 16 KiB. Header sets are limited to 64 fields, 8 KiB aggregate name/value bytes and 2 KiB per value. Upstream health bodies are at most 2 KiB. The manifest has at most two members and a 4 KiB file bound. These limits describe application buffers, entry counts and concurrency; they are not an OS memory sandbox or a complete RSS ceiling.

`received == inflight + sum(outcomes.values())` is maintained under the state lock. Terminal outcomes are completed, rejected, busy, no_healthy, timeout, bad_gateway, disconnected and internal_error. Completed counts update only after downstream send returns, and do not prove that an end user consumed the bytes. Each fixed upstream has selection, succeeded/failed, probe, recovery and health state counters. No unbounded per-request history, raw body log, arbitrary label map or user identifiers are retained.

The trusted local scope has no TLS, authentication, public listener, persistent routing state, cache, quorum, circuit-breaker tuning, request replay or exactly-once execution. A timed-out POST has an unknown upstream execution outcome.

## Reserved independent challenge

Least-connections routing with synchronized counters and a deterministic comparison is **unimplemented**. The current selection algorithm is round-robin only; admission counters do not implement least-connections scheduling.
