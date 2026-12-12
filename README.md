# EOSC Digital Twin PoC: Asynchronous High-Energy Physics Pipeline

## Executive Summary

This repository contains a Proof-of-Concept (PoC) data pipeline I engineered to simulate the ingestion, buffering, processing, and zero-copy visualization of a High-Energy Physics Digital Twin.

I aligned the architecture strictly with **European Open Science Cloud (EOSC-Synergy)** guidelines:

* **D3.1 (Software Quality):** Containerized, decoupled microservices (`v2.1.0`) with [CONTRIBUTING.md](CONTRIBUTING.md), service policies (`docs/policies/` `[SvcQC.Pol]`), OpenAPI contract verification (`[SvcQC.Api]`), and containerized load testing (`[SvcQC.Per]`).
* **D3.2 (Service Integration / SQAaaS):** Self-contained ephemeral CI stack (`.sqa/docker-compose.yml`) and declarative JePL Pipeline-as-Code (`.sqa/config.yml` + `Jenkinsfile`) automating `ruff` (`[QC.Sty]`), `bandit` SAST (`[QC.Sec]`), `pytest-cov >= 70%` (`[QC.Uni]`), functional + `[SvcQC.Per]` verification, and `LICENSE`/`CITATION.cff`/`CONTRIBUTING.md`/`docs/policies/` (`[QC.Doc]`/`[QC.Lic]`/`[QC.Met]`).
* **D3.3 (FAIR Data Principles):** Machine-actionable JSON-LD (`application/ld+json` with HTTP `Accept` negotiation, resolvable `PUBLIC_BASE_URL` PIDs, QUDT `unitUri`, `datePublished`/`dateModified`, CERN CMS Open Data `isBasedOn` DOI) and RFC 8288 `Link` headers on Apache Arrow IPC streams.

## 🆕 What's New in `v2.1.0` (Phase 7.2 Upgrades)

`v2.1.0` hardens cold-boot determinism, data-path streaming, broker reliability, FAIR interoperability, and EOSC-Synergy D3.1/D3.2/D3.3 quality compliance:

* **Cold-Boot Determinism & Ephemeral JePL CI (`7.2A`):** Split O(1) `to_regclass` vs occupancy checks in `db/bootstrap_db.sh` for clean PostgreSQL 18 cold boots; mounted backups safely under `./backups:/opt/backup:ro`; introduced self-contained `.sqa/docker-compose.yml` (`-p stef-sqa`) requiring zero `.env` or `backup.dump`; removed unused `numpy` from `[compute]` and reduced Docker build context via `.dockerignore`.
* **Bounded Zero-Copy Streaming, 5-Guardrail Oracle & Deep Probes (`7.2B`):** Replaced ad-hoc ADBC connections with a bounded `LifoQueue` pool (`autocommit=True`, zero `idle in transaction`) and incremental Apache Arrow IPC chunk streaming (`GET /physics/z-bosons`); activated all 5 fail-closed PostgreSQL 18 kinematic guardrails; added deep `/health` & `/health/ready` (`HTTP 503` on Postgres/Redis outage), `/health/live`, dynamic `GET /telemetry/metadata` sensor bounds for Tier-4 UI, and atomic POSIX worker heartbeats.
* **Redis 8 Streams, DLQ & Live Pub/Sub Reload (`7.2C`):** Upgraded Tier-1 to `redis:8-alpine` with AOF persistence (`everysec`); migrated ingestion/consumption from legacy lists to atomic Lua `XLEN`+`XADD` Streams, Consumer Groups (`XREADGROUP` with `NOGROUP` self-heal), PostgreSQL-commit-before-`XACK`/`XDEL`, Dead-Letter Queue (`cms_collisions_dlq`), `XAUTOCLAIM` stale-PEL recovery, cooperative `10s` `SIGTERM` draining, and live `POST /knowledge-base/reload` propagation via Redis Pub/Sub.
* **EOSC D3.3 FAIR Remediation & D3.1 Governance/QA (`7.2D`):** Added idempotent `date_published`, `unit_uri` (QUDT), and `source_dataset_doi` (CERN CMS Open Data DOI) columns to `core.fair_dataset_profiles`; replaced dead `w3id.org` PIDs with resolvable `PUBLIC_BASE_URL` URIs; served `application/ld+json` with HTTP `Accept` negotiation (`application/ld+json`, `application/json`, `*/*`, `406`); added hermetic QA & OpenAPI `[SvcQC.Api]` tests (`86.78%` branch+statement coverage, zero DB pollution), `[SvcQC.Per]` load harness (`stef_twin.sim.perf_gate`), `CONTRIBUTING.md`, and `docs/policies/` (`[SvcQC.Pol]`).

## 🏗️ System Architecture

I shattered the monolithic infrastructure into an event-driven, fully asynchronous microservice architecture spanning five atomic tiers over an isolated Docker network (`stef_net`).

1. **Tier-0: API Gateway (`FastAPI`)**
* Acts as the ingestion node. I deployed ASGI middleware to reject massive payloads before memory allocation.
* Executes an atomic Lua script to enforce HTTP backpressure, securely offloading telemetry to the broker.


2. **Tier-1: Message Broker (`Redis 8 Streams`)**
* Persistent AOF Redis 8 Streams (`cms_collisions_stream`), Consumer Groups, Dead-Letter Queue (`cms_collisions_dlq`), `XAUTOCLAIM` stale-PEL recovery, and Redis Pub/Sub live Knowledge Base reload notifications (`stef_kb_reload`).


3. **Tier-2: Compute Engine (`Python asyncio` + `Polars`)**
* A headless pool of asynchronous workers consuming Redis 8 Streams via `XREADGROUP`, committing PostgreSQL 18 batches strictly before `XACK`/`XDEL`, executing Rust-backed Polars vectorized relativistic kinematics, and publishing atomic POSIX health heartbeats.


4. **Tier-3: Sovereign State (`PostgreSQL 18` + `pgvector`)**
* Persistent storage layer hosting `public.telemetry`, `public.physics_events`, and the DB-centric `core`/`physics` Knowledge Base (`kinematic_guardrails`, `particle_resonances`, `fair_dataset_profiles`, and SAP T100 templates) synchronized idempotently via `db/bootstrap_db.sh` with Index-Only Scan covering indexes.


5. **Tier-4: Presentation Layer (`Streamlit` + `PyArrow`)**
* Zero-copy visualization dashboard. Intercepts raw Inter-Process Communication (IPC) binary streams via ADBC drivers, entirely bypassing JSON serialization overhead.



## ⚛️ The Physics Payload: CERN CMS Open Data

To validate the pipeline under realistic computational loads, the system processes public collision data from the **CERN CMS Detector** (Dimuon dataset).

The `Polars` compute workers calculate the **Invariant Mass ($M$)** of muon pairs using relativistic kinematics:


$$M = \sqrt{2 p_{t1} p_{t2} (\cosh(\eta_1 - \eta_2) - \cos(\phi_1 - \phi_2))}$$

**Current Benchmark Metrics:**

* Successfully ingested and processed **4,108 relativistic collision events**.
* Isolated **105 Z-Boson mass resonances** (~91.2 GeV) under heavy concurrent load.

## 🛡️ Site Reliability Engineering (SRE) Features

I engineered this pipeline for absolute resilience in distributed Grid environments:

* **Deterministic Deployment:** The `deploy.sh` orchestrator probes TCP sockets (`pg_isready`) to enforce strict boot sequencing, eliminating race conditions between the State and Compute tiers.
* **Zero-Copy Memory Access:** I implemented ADBC (`adbc_driver_postgresql`) to stream database tables directly into Apache Arrow binary format, instantiating DataFrames without memory replication.
* **Restricted Kernel Footprint:** I dropped all unnecessary OS capabilities (`cap_drop: [ALL]`) across the compute and presentation containers to minimize the attack surface.
* **Component-Aware Compilation:** I injected specific `uv` build arguments (`api`, `compute`, `ui`) to ensure containers compile only the absolute minimum required dependencies.

## 🚀 Quick Start (Local Deployment)

**Prerequisites:** Docker and Docker Compose.

1. Configure `.env` from `.env.example`, then execute deterministic 5-tier deployment and PostgreSQL 18 schema synchronization:

```bash
bash ./deploy.sh
```

2. Verify idempotent synchrotron telemetry hydration inside Tier-2 (`stef-worker`):

```bash
docker compose exec stef-worker python -m stef_twin.sim.telemetry_ingest
```

3. Fire a bounded CERN CMS dimuon collision burst across `stef_net`:

```bash
docker compose exec -e BEAM_MAX_BATCHES=5 stef-worker python -m stef_twin.sim.beam_simulator
```

4. Execute the isolated ephemeral EOSC-Synergy D3.1/D3.2/D3.3 Quality Gate (`ruff`, `bandit`, `pytest --cov >= 70%`, `[SvcQC.Per]` load gate, and `qc_doc`):

```bash
docker compose -p stef-sqa -f .sqa/docker-compose.yml up -d --wait \
  && docker compose -p stef-sqa -f .sqa/docker-compose.yml exec -T stef-qa sh -c \
     "ruff check src tests && bandit -c pyproject.toml -r src/stef_twin && pytest --cov -q --tb=short && python -m stef_twin.sim.perf_gate" \
  && docker compose -p stef-sqa -f .sqa/docker-compose.yml down -v
```

5. Run the containerized `[SvcQC.Per]` load verification profile against a live stack:

```bash
docker compose --profile perf run --rm stef-perf
```

*Access the Zero-Copy Arrow IPC & FAIR JSON-LD Dashboard at `http://127.0.0.1:8501`.*

## 📜 Governance & Service Policies (EOSC D3.1 `[QC.Man]` / `[SvcQC.Pol]`)

* [Contributing Guidelines](CONTRIBUTING.md)
* [Acceptable Use Policy](docs/policies/ACCEPTABLE_USE_POLICY.md)
* [Terms of Use](docs/policies/TERMS_OF_USE.md)
* [Privacy Policy](docs/policies/PRIVACY_POLICY.md)

## 🗺️ Future Architectural Enhancements

* [x] **Memory Optimization:** Implement Zero-Copy memory architecture using Apache Arrow and ADBC.
* [x] **Observability:** Deploy an isolated Presentation Layer (Streamlit) communicating strictly via REST IPC streams.
* [ ] **High Availability:** Refactor the deployment topology into Kubernetes Helm charts for auto-scaling Compute nodes.
* [x] **Quality Assurance (EOSC D3.1, D3.2 & D3.3):** Implemented isolated ephemeral CI/CD Quality Gates (`.sqa/docker-compose.yml`, `.sqa/config.yml`, `Jenkinsfile`) enforcing `ruff`, `bandit` SAST, `pytest-cov` (`>85%` branch+statement coverage), OpenAPI `[SvcQC.Api]`, `[SvcQC.Per]` load harness, and FAIR JSON-LD content negotiation.

---

*Engineered as a technical artifact for EOSC infrastructure integration and evaluation.*