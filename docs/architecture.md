# Architecture and lease boundaries

`leasefinder.registry.Registry` owns volatile state behind one lock. Each operation samples its injected monotonic clock once, expires due records, then performs validation and mutation or returns a coherent snapshot. No network await occurs under the lock. No wall-clock timestamps are used as lease deadlines.

## Identity and replay

Stable service/instance IDs identify logical slots. A process-incarnation UUID identifies the current service process. A registry boot UUID changes on every restart. Each newly accepted registration increments a generation within that boot and creates an opaque lease token. Heartbeat and deregistration bind boot epoch, service, instance, generation and token. Tokens are not returned by discovery or health.

Registration also carries an attempt UUID and the current registry boot. An exact retry while active returns the original lease without extending it. Reusing that attempt with changed fields fails; replay after expiry/deregistration fails. A fresh registration cannot replace an active owner. After expiry or release, a new attempt receives a fresh generation. Ended attempts remain as bounded tombstones so delayed requests cannot resurrect them. Restart clears all volatile state, changes boot identity and invalidates old registration and lease requests.

Three-second leases expire at equality. Renewal received before expiry sets the deadline to current monotonic time plus three seconds. A heartbeat arriving at or after expiry cannot revive a lease. Discovery and health perform lazy expiry themselves; no background expiry thread is needed. UUID uniqueness is the conventional probabilistic assumption, not a distributed-consensus guarantee.

## HTTP contract

| Endpoint | Behavior |
|---|---|
| Registry `GET /health` | Boot epoch, active/lifetime counts and PID; no tokens |
| Registry `POST /registrations` | Create 201; exact active retry 200; stale/conflicting registration 409; capacity 429 |
| Registry `POST /heartbeats` | Exact current credential renews 200; stale or expired 409 |
| Registry `POST /deregistrations` | Exact current credential removes 200; stale or already removed 409 |
| Registry `GET /discover/echo` | Lexically sorted, unexpired allowlisted records; an empty result is valid |
| Instance `GET /health` | Local process identity and membership state; ready HTTP is separate from current registration |
| Instance `GET /work` | Bounded fictional message plus service, instance, incarnation and PID |

Request fields are exact and strictly typed. Duplicate JSON keys, nonfinite numeric values, unknown fields and unsupported identities fail validation. Request/response bodies are capped at4096 bytes. Uploads have a two-second total deadline; client operations have a one-second total deadline, including streamed response reads. Redirects, proxy environment and compressed responses are disabled/rejected. The startup endpoint allowlist contains exactly the two fixed loopback identities. Registration does not trigger network scanning.

## Instance and client lifecycle

An instance first verifies its own HTTP identity, obtains the registry boot and registers. Its background task renews every0.5 seconds. After a failed heartbeat it treats membership as uncertain, discards the stale credential and attempts fresh registration under the current boot. Recovery stops after12 consecutive failures; there is no growing retry queue. Graceful shutdown cancels the task, attempts one bounded deregistration and closes its HTTP client. Abrupt interruption relies on expiry.

Discovery does not eliminate the race between an advertised lease and the later HTTP request. The client validates the fixed endpoint and verifies service, instance and process-incarnation identity on the actual response. A replacement process at the same port cannot satisfy a response for an old incarnation. The base policy selects the first lexical instance; no weighted, random or least-loaded policy is implemented.

## Runtime instrumentation and limitations

The demonstration prebinds owned sockets and passes validated descriptors to children. An optional inherited pipe reports one instance registration to the trusted parent for stale-operation tests. This pipe is not an HTTP endpoint, and published evidence hashes its token. Children inherit the harness process group; the harness signals only exact Popen children and verifies cleanup. Unit tests using protocol peers are explicitly labeled.

The system has a single registry, no persistence, replication, consensus, authentication or cross-machine clock protocol. Local machine ownership is trusted. Loopback and opaque lease tokens do not establish a security boundary against a malicious local owner. A newly restarted registry must be repopulated; long outages may exhaust instance recovery and require an operator restart.
