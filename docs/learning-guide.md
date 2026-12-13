# Learning guide

All personal checkpoints are pending. An implemented application and passing automated checks do not establish independent understanding or completion.

1. Pending documentation review: explain why the fixed endpoint allowlist prevents arbitrary URL forwarding and why loopback-only operation still needs input bounds.
2. Pending code walkthrough: follow one POST from admission through header sanitization, round-robin selection, byte forwarding and terminal counter release.
3. Pending health review: draw a stale probe arriving after a request failure, then explain how the epoch check prevents it from overwriting newer state.
4. Pending HTTP review: identify the difference between a header removed from the incoming hop and a fresh Host, Content-Length or connection-control field generated for the next hop.
5. Pending failure review: distinguish an upload timeout, selected-upstream failure, no healthy target, overload and downstream disconnect.

## Guided investigation

Predict the first eight destinations before running the real demo. Explain why reading stats and polling health must not move the cursor. Stop one owned upstream and identify the evidence that health checks removed it; restart it and distinguish its stable service ID from its new PID and generation.

Read the slow-drip test. Explain why a per-read inactivity timeout alone can permit a long-running request, and locate the absolute deadline. Inspect the blocked-send test and explain why the server cannot change a status after sending its response headers.

Trace a request with two mixed-case Connection fields. List every header removed in each direction. Verify that unrelated end-to-end headers survive and that the POST body digest is unchanged.

## Source reading order and core concepts

Read `flowbalancer/models.py`, then `headers.py`, `pool.py`, `proxy.py`, `upstream.py` and `__main__.py`. Follow that with `scripts/demo.py` and the tests for each module. Locate validation before forwarding, selection under synchronization, the absolute deadline, and cleanup on cancellation.

A proxy accepts one HTTP request and makes a separate request to an upstream service. Round-robin selection rotates through eligible targets. A health probe is an observation at one moment, not a promise that the next request will succeed. An epoch is a version counter that prevents an older probe result from replacing newer state. Hop-by-hop headers describe one network hop and must be rebuilt or removed when crossing the proxy boundary.

## Interview questions

1. What race occurs if a stale successful health probe can overwrite a newer request failure?
2. Why must a proxy remove fields named by Connection as well as Connection itself?
3. How does an absolute deadline bound a peer that repeatedly sends a small amount of data?
4. Why can automatically retrying a timed-out POST duplicate a committed effect?
5. How can an admission counter leak on cancellation, and which test checks its release?

Explain each answer using the code and retained observations. Documentation review and personal mastery remain pending.

## Reserved independent challenge — not implemented

Implement least-connections routing with synchronized counters and a deterministic comparison against round-robin. Define exactly when an active connection/request counter increments and decrements, including cancellations, timeouts and unhealthy-node transitions. Use controlled service durations and a fixed request schedule; separate measured observations from performance claims. Do not reuse or relabel the existing round-robin admission counter as a completed least-connections implementation.

The learner must design and implement this change independently, retain meaningful tests and explain the result. Documentation review, personal walkthrough and independent practice remain pending until that evidence is reviewed. Publication supports **Implemented** after release verification; **Completed** requires genuine learning completion.
