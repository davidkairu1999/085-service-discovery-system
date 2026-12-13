# 085 — Service Discovery System

A bounded local registry discovers two independently running HTTP instances of a fictional `echo` service. Registration, heartbeats, expiry and deregistration use generation-bound leases. A real client discovers an endpoint and verifies the responding process identity.

The registry is intentionally in memory. Restart clears registrations and creates a new boot epoch, so prior lease credentials cannot become valid again when generation numbering restarts. This is a single-registry educational laboratory, without replication or production authentication.

## Verified authoring results

The full authoring gate passed **68 tests**, Ruff lint/format, dependency consistency, hash-locked dependency audit, source/wheel builds and clean installed-wheel verification. Coverage measured **467/488 statements (95.70%)**, **102/116 branches (87.93%)**, and **94.21% combined**. The Python audit checked **53 distributions with zero returned known findings**. The final-source direct demonstration passed six scenarios in **14.0021 seconds**, and the clean installed wheel repeated them in **8.2040 seconds**, with every recorded cleanup condition true. These are tiny synthetic-run observations, not performance benchmarks.

Exact published-commit Linux CI and shared portfolio/index synchronization are separate mission checkpoints. Personal learning remains pending.

## Setup

Use Python 3.12 in this independent repository:

```sh
python3.12 -m venv .venv
.venv/bin/python -m pip install --require-hashes -r requirements-dev.txt
.venv/bin/python -m pip install --no-deps --no-build-isolation -e .
.venv/bin/python -m pip check
mkdir -p .scratch evidence
```

## Run three owned processes

Use three separate terminals from this directory. The three ports must be distinct and unused; these commands never scan or replace a process already using a port.

```sh
.venv/bin/leasefinder registry --registry-port 18085 --alpha-port 18086 --beta-port 18087
```

```sh
.venv/bin/leasefinder instance --instance alpha --registry-port 18085 --alpha-port 18086 --beta-port 18087
```

```sh
.venv/bin/leasefinder instance --instance beta --registry-port 18085 --alpha-port 18086 --beta-port 18087
```

Discover the currently leased instances and make one actual request:

```sh
.venv/bin/leasefinder discover --registry-port 18085 --alpha-port 18086 --beta-port 18087
.venv/bin/leasefinder request --registry-port 18085 --alpha-port 18086 --beta-port 18087
```

The base client chooses the first instance in lexical order and fails explicitly if it becomes unavailable; it does not silently return a fabricated response or retry a different endpoint. Stop only your foreground processes with Ctrl-C. Graceful instance shutdown attempts bounded deregistration; an interrupted instance expires when its three-second lease elapses.

## Real demonstration and checks

```sh
PROJECT100_EVIDENCE_DIR="$PWD/evidence" .venv/bin/python scripts/demo.py
.venv/bin/ruff check leasefinder tests scripts
.venv/bin/ruff format --check leasefinder tests scripts
.venv/bin/pytest --cov=leasefinder --cov-branch --cov-report=term-missing
.venv/bin/python -m pip_audit -r requirements-dev.txt --require-hashes --disable-pip
.venv/bin/python -m build --no-isolation
.venv/bin/python scripts/verify_wheel.py
```

The demonstration owns one registry and two real service children, records actual HTTP operations and preserves partial evidence on failure. Its stdout JSON must equal `evidence/runtime.json`; lease tokens are replaced with SHA256 fingerprints in that public receipt. Installed-wheel verification creates a distinct runtime observation. See [verification](docs/verification.md) for measured results; source tests and a successful process exit alone do not prove a real distributed run.

## Contract and limits

Only `echo/alpha` and `echo/beta` at the configured canonical `http://127.0.0.1:PORT` endpoints may register. The registry never probes arbitrary addresses. It retains at most two active leases and 128 successful registration-attempt records per boot, including ended-attempt tombstones. Reaching this lifetime bound requires an intentional registry restart.

Heartbeats run every 0.5 seconds. Expiry uses injected monotonic time in tests and the real monotonic clock in production; `now >= deadline` is expired. Discovery reports unexpired liveness leases, not a guarantee that a process cannot fail immediately afterward. Network operations have whole-operation deadlines and bounded response bytes. Twelve consecutive instance recovery failures stop automatic recovery and remain visible as `recovery_exhausted`.

See [architecture](docs/architecture.md), [learning guide](docs/learning-guide.md) and [project report](docs/project-report.md). Personal review, walkthrough and independent implementation remain pending. The reserved weighted healthy-instance selection challenge is unimplemented.
