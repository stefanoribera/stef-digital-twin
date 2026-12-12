# Terms of Use

**Service**: `stef-digital-twin` (EOSC High-Energy Physics Digital Twin Infrastructure)  
**Compliance Baseline**: EOSC-Synergy D3.1 (`[SvcQC.Pol]`)  
**Effective Date**: 2026-12-11

## 1. Scope of Service

`stef-digital-twin` provides containerized microservices exposing machine-actionable FAIR JSON-LD telemetry (`GET /telemetry/{sensor_id}`, `GET /telemetry/metadata`), zero-copy Apache Arrow IPC physics streams (`GET /physics/z-bosons`, `GET /physics/z-bosons/metadata`), and kinematic collision ingestion (`POST /collision`).

## 2. Licensing & Attribution

- **Source Code**: Licensed under the **Apache License, Version 2.0** (`LICENSE`).
- **Synchrotron Telemetry Dataset**: Exposed under **CC-BY-4.0** (`https://creativecommons.org/licenses/by/4.0/`).
- **Reconstructed Z-Boson Dimuon Stream**: Derived from public CERN CMS Open Data (`https://doi.org/10.7483/OPENDATA.CMS.XBN9.HFGT`) and exposed under **CC0 1.0 Universal** (`https://creativecommons.org/publicdomain/zero/1.0/`).
- **Citation**: Any publication, derivative software, or benchmark utilizing this platform must cite the repository according to `CITATION.cff` (CFF v1.2.0) and acknowledge the upstream CERN CMS Open Data DOI where applicable.

## 3. Operational Availability & Probes

Service readiness and liveness are exposed transparently via `/health/live`, `/health/ready`, and `/health` (`[SvcQC.Mon]`). The platform is operated on a best-effort research infrastructure basis without commercial uptime guarantees.

## 4. Limitation of Liability

Unless required by applicable law or agreed to in writing, the software and hosted endpoints are provided on an **"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND**, express or implied, in accordance with Section 7 and Section 8 of the Apache License 2.0.

## 5. Policy Updates

These Terms of Use are version-controlled alongside the software repository and updated synchronously with Semantic Versioning releases.
