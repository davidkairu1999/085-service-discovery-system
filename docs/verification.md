# Verification evidence and scope

Deterministic tests exercise an injected monotonic clock, actual lock-protected registry state, strict HTTP schemas, owned descriptors, explicit protocol fixtures and total request deadlines. They cover stale registration/heartbeat/deregistration, expiry equality, restart epochs, capacity tombstones, concurrent registration, response identity and cleanup failures. These tests are not evidence that separate service processes ran.

The real demonstration must retain actual registrations, discovery and work requests, heartbeat renewal, interrupted-instance expiry, an honest request failure during the stale advertisement window, new-incarnation registration, rejected stale operations, explicit current-owner deregistration and registry-restart recovery. Every owned process, listener, descriptor and client must close. Failed runs preserve partial receipts and invalidate an older PASS.

The first genuine direct run passed all six runtime scenarios in 12.4368 seconds; its separate receipt is retained in `docs/first-runtime.json`. This is one observation, not a performance benchmark. After stricter peer-error classification, the final-source direct run passed all six scenarios in 14.0021 seconds with all cleanup assertions true; `docs/direct-runtime.json` retains its exact receipt (SHA256 `027648b259cb93e252a3657773a9b84ce82572d1265bcecf5fbb7dc179f3c540`). The current deterministic suite passed 68 tests, with the upstream warning retained. The full authoring and installed-package gates now passed as recorded below; published-commit CI is a separate release checkpoint. Evidence is stored separately as `evidence/runtime.json`, `evidence/installed-runtime.json`, `evidence/installed-wheel.json`, `evidence/quality.json`, coverage/test receipts and the hash-locked Python dependency audit. Direct and installed runtime observations must not be conflated. The runtime stdout must equal its retained JSON, with token fingerprints rather than bearer values.

The Starlette TestClient's upstream HTTPX deprecation warning is retained when present. No warning or failure is silently treated as a pass. Published-commit Actions, portfolio deployment and master-index synchronization are separate later lifecycle gates.

No performance, distributed-consensus, durable-registry, production-security or personal-learning completion claim is made.

## Recorded authoring verification — 2026-12-12 (America/New_York)

The full quality runner passed Ruff lint and format, pytest, dependency consistency, hash-locked dependency audit, source/wheel builds, and a clean installed-wheel real runtime demonstration.

- Tests: 68 collected, 0 failures, 0 errors, 0 skipped.
- Statements: 467/488 (95.70%).
- Branches: 102/116 (87.93%).
- Combined coverage: 94.21%.
- Dependency audit: 53 distributions, 0 known findings at audit time.
- Direct actual runtime: PASS; 6 named scenario checks, reported separately from pytest cases.
- Clean installed wheel: real network/process demonstration passed from outside the source tree; temporary environment removed.
- Scoped cleanup: every recorded direct and installed-runtime cleanup condition passed.

Measurements: [quality.json](quality.json), [direct runtime](runtime.json), [installed runtime](installed-runtime.json), and [captured demonstration](demo.txt). The two runtime executions are repeated verification, not distinct feature or test-case counts. Their timings are measurements of a tiny synthetic demonstration, not throughput or scalability benchmarks.

This authoring evidence is distinct from Linux GitHub Actions. The batch release checkpoint records the matching published SHA and successful CI run. Source fingerprints cover program, tests, runtime scripts and dependency/CI configuration; report sealing happens afterward. The authoring archive hash describes the archive built during that gate, before these measured reports were sealed. CI builds the published documentation too. Dependency audit coverage does not constitute a complete native-library or infrastructure security assessment. Personal documentation review, code walkthrough and independent practice remain pending.
