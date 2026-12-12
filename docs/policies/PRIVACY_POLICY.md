# Privacy Policy

**Service**: `stef-digital-twin` (EOSC High-Energy Physics Digital Twin Infrastructure)  
**Compliance Baseline**: EOSC-Synergy D3.1 (`[SvcQC.Pol]`) & Regulation (EU) 2016/679 (GDPR)  
**Effective Date**: 2026-12-11

## 1. Data Minimization & Absence of Personal Data

`stef-digital-twin` is a strictly scientific data pipeline processing non-personal physical measurements:

- Synthetic synchrotron radiation dosimetry (`sensor_id`, `timestamp`, `radiation_level` in `mSv/h`).
- Publicly released CERN CMS Open Data dimuon particle kinematics (`pt`, `eta`, `phi`, reconstructed invariant mass in `GeV/c^2`).

The platform does **not** require user accounts, does **not** collect Personally Identifiable Information (PII), and does **not** store tracking cookies or browser analytics in the Streamlit presentation tier (`Tier-4`).

## 2. Operational Logs & Security Telemetry

Container stdout/stderr operational logs record ASCII UTC/local timestamps (seconds precision), service component identifiers, HTTP status codes, and aggregate batch counters solely for fault diagnosis, backpressure auditing, and security monitoring. Logs explicitly suppress:

- API keys (`X-API-Key`), database passwords, and Redis credentials.
- Raw malformed JSON payloads containing `NaN`/`Infinity` values.

## 3. Data Retention

- Ephemeral CI/CD runs (`stef-sqa`) destroy all volumes and logs immediately upon gate completion (`docker compose down -v`).
- Production operational logs follow host container runtime rotation policies and are retained only as required for infrastructure security and reliability diagnostics.

## 4. Data Subject Rights & Contact

Because no personal data is collected or processed by `stef-digital-twin`, automated profiling does not occur. For privacy inquiries, operational log audits, or GDPR requests related to IFCA / EOSC deployments, contact the repository maintainers listed in `CITATION.cff` via the official project repository.
