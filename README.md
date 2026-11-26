# EOSC Digital Twin PoC: Asynchronous High-Energy Physics Pipeline

## Executive Summary

This repository contains a Proof-of-Concept (PoC) data pipeline I engineered to simulate the ingestion, buffering, processing, and zero-copy visualization of a High-Energy Physics Digital Twin.

I aligned the architecture strictly with **European Open Science Cloud (EOSC-Synergy)** guidelines:

* **D3.1 (Software Quality):** Containerized, decoupled microservices built via component-aware dependency trees.
* **D3.2 (Service Integration / SQAaaS):** Declarative JePL Pipeline-as-Code (`.sqa/config.yml` + `Jenkinsfile`) automating `ruff` (`[QC.Sty]`), `bandit` SAST (`[QC.Sec]`), `pytest-cov` `>=70%` (`[QC.Uni]`), and `LICENSE`/`CITATION.cff` (`[QC.Lic]`/`[QC.Met]`).
* **D3.3 (FAIR Data Principles):** Implementation of JSON-LD metadata for machine-actionable interoperability.

## 🏗️ System Architecture

I shattered the monolithic infrastructure into an event-driven, fully asynchronous microservice architecture spanning five atomic tiers over an isolated Docker network (`stef_net`).

1. **Tier-0: API Gateway (`FastAPI`)**
* Acts as the ingestion node. I deployed ASGI middleware to reject massive payloads before memory allocation.
* Executes an atomic Lua script to enforce HTTP backpressure, securely offloading telemetry to the broker.


2. **Tier-1: Message Broker (`Redis 7.2`)**
* In-memory FIFO queue decoupling the ingestion layer from the compute layer.


3. **Tier-2: Compute Engine (`Python asyncio` + `Polars`)**
* A headless pool of asynchronous workers. Pulls payloads from Redis and utilizes the Rust-backed Polars engine for hardware-squeezed, vectorized kinematic calculations.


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

4. Execute the containerized EOSC-Synergy D3.1/D3.2/D3.3 Quality Gate (`ruff`, `bandit`, `pytest --cov >= 70%`):

```bash
docker compose --profile qa run --rm stef-qa sh -c "ruff check src tests && bandit -c pyproject.toml -r src/stef_twin && pytest --cov"
```

*Access the Zero-Copy Arrow IPC & FAIR JSON-LD Dashboard at `http://127.0.0.1:8501`.*

## 🗺️ Future Architectural Enhancements

* [x] **Memory Optimization:** Implement Zero-Copy memory architecture using Apache Arrow and ADBC.
* [x] **Observability:** Deploy an isolated Presentation Layer (Streamlit) communicating strictly via REST IPC streams.
* [ ] **High Availability:** Refactor the deployment topology into Kubernetes Helm charts for auto-scaling Compute nodes.
* [x] **Quality Assurance (EOSC D3.1 & D3.2):** Implemented containerized CI/CD Quality Gates (`stef-qa`, `.sqa/config.yml`, `Jenkinsfile`) enforcing `ruff`, `bandit` SAST, and `pytest-cov` (`~80%` branch+statement coverage, exceeding the 70% baseline).

---

*Engineered as a technical artifact for EOSC infrastructure integration and evaluation.*