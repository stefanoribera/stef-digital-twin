# Acceptable Use Policy (AUP)

**Service**: `stef-digital-twin` (EOSC High-Energy Physics Digital Twin Infrastructure)  
**Compliance Baseline**: EOSC-Synergy D3.1 (`[SvcQC.Pol]`)  
**Effective Date**: 2026-12-11

## 1. Purpose & Authorized Use

This Acceptable Use Policy governs access to the `stef-digital-twin` API Gateway (`Tier-0`), Redis 8 Streams ingestion pipeline (`Tier-1`/`Tier-2`), sovereign PostgreSQL 18 state (`Tier-3`), and Streamlit visualization terminal (`Tier-4`). The service is intended solely for:

- Scientific research, High-Energy Physics kinematic simulation (CERN CMS Dimuon Open Data), and FAIR metadata interoperability evaluation.
- Automated quality assurance, CI/CD verification, and reproducibility studies aligned with IFCA / EOSC-Synergy guidelines.

## 2. Prohibited Activities

Users and automated clients must **not**:

1. Attempt to bypass, brute-force, or extract `X-API-Key` credentials, PostgreSQL credentials, or Redis credentials.
2. Intentionally trigger denial-of-service conditions, memory exhaustion, or unbounded payload floods outside authorized isolated CI stress tests (`[SvcQC.Per]`).
3. Circumvent ASGI body-size enforcement (`HTTP 413`), kinematic firewall guardrails (`PhysicsOracle`), or Redis Streams backpressure controls (`HTTP 503` + `Retry-After`).
4. Transmit personal data, classified material, or non-scientific payloads to `/collision` or any service endpoint.
5. Attempt container escape, privilege escalation, or unauthorized access across network boundaries (`stef_net` / `sqa_net`).

## 3. Technical Enforcement & Backpressure

- Unauthenticated write requests to `POST /collision` and `POST /knowledge-base/reload` are rejected with `HTTP 401` using constant-time key verification.
- Oversized HTTP payloads (including chunked transfer streams) are terminated at ASGI layer 0 with `HTTP 413`.
- Non-physical kinematics violating LHC Run-3 / CMS acceptance guardrails are rejected with `HTTP 422` (`HARD_STOP`) or routed to the Dead-Letter Queue (`cms_collisions_dlq`).
- Queue saturation enforces deterministic `HTTP 503` backpressure with `Retry-After: 1`.

## 4. Incident Response

Violations of this policy may result in immediate API key revocation, IP/network isolation, and incident reporting to IFCA / EOSC infrastructure security contacts.
