# Learning guide — personal work pending

Implementation verification and personal learning are separate. Documentation review, a personal code walkthrough and an independently implemented change remain pending.

Read `models.py`, `registry.py`, `client.py`, `api.py`, `__main__.py`, then `scripts/demo.py`. Follow one registration through an exact retry, heartbeat, expiry and later generation. Compare the deterministic clock tests with the separate real-process receipt.

A stable ID names a logical service slot. An incarnation names one running process. A lease gives temporary membership, while a generation and token distinguish its current owner. Discovery is a snapshot; it cannot guarantee the endpoint stays alive until a request arrives.

Predict what happens when a heartbeat arrives exactly at expiry, an old deregistration arrives after a new owner registers, and a delayed registration retry arrives after its attempt ended. Explain why a registry restart needs a new boot identity even when its generation counter resets.

For debugging, inspect local instance membership separately from registry discovery. Explain why a healthy HTTP process can be unregistered and why a recently failed instance can briefly remain advertised. Trace a bounded recovery failure without changing ports or terminating unrelated processes.

Interview practice: explain monotonic versus wall-clock deadlines, idempotent registration versus renewal, tombstone capacity, discovery/request races and the limits of single-registry availability. Use actual receipts for engineering claims; do not infer throughput or production reliability from one demonstration.

## Reserved independent challenge

Add weighted healthy-instance discovery with deterministic seeded selection. This challenge is deliberately **unimplemented**. Design the weight validation, zero-weight behavior, reproducibility contract and focused selection tests, then implement and verify the change independently.

Automation does not mark any personal learning item complete.
