# Contributing to `stef-digital-twin`

This project follows **EOSC-Synergy D3.1 (`[QC.Man]`, `[QC.Wor]`)**, **D3.2 (JePL / SQAaaS)**, and **D3.3 (FAIR Data Principles)** software engineering standards for deployment on IFCA / EOSC infrastructure.

## 1. Execution Environment (100% Dockerized)

- Never run host Python, host `pytest`/`ruff`/`bandit`, or `pip`.
- Manage dependencies exclusively through `pyproject.toml` and Astral `uv` inside Docker:
  ```bash
  docker compose --profile lock run --rm stef-lock uv lock
  ```
- Never commit `.env`, database dumps (`backups/`, `*.dump`), or local credentials. Use `.env.example` as the template for local secrets.

## 2. Coding & Architectural Standards

- **Flat AST**: Place all imports at file top; zero nested `def` statements or inner closures.
- **Single-Line Signatures**: Every `def` and `async def` signature must fit on a single physical line (`<= 160` characters, Ruff compliant).
- **PostgreSQL 18 Integrity**: Maintain 3NF–5NF schemas; enforce `ON DELETE RESTRICT` on all foreign keys (zero `CASCADE`); keep all DDL (`db/ddl/`) and DML (`db/dml/`) idempotent (`IF NOT EXISTS`, `ON CONFLICT DO UPDATE`).
- **Type & Null Safety**: Wrap Polars aggregations (`.sum()`, `.max()`, `.min()`, `.mean()`) with `(val or 0)` or `.fill_null(0)`; explicitly cast SQL scalar parameters with `int()`, `float()`, `str()`, or `bool()`.
- **Zero Magic Numbers**: Do not hardcode physical constants, detector limits, sensor bounds, or FAIR metadata in Python; hydrate dynamically from PostgreSQL 18 (`core` / `physics`).
- **Language & Logging**: Use English for code/SQL identifiers and documentation. Use Spanish for Python docstrings, inline comments, UI labels, and ASCII-only operational logs (`datefmt='%Y-%m-%d %H:%M:%S'`, seconds precision).

## 3. Branching, Commits & Pull Requests

1. Branch from `main` using descriptive names (`feat/<scope>`, `fix/<scope>`, `docs/<scope>`).
2. Write atomic Conventional Commits (`feat:`, `fix:`, `chore:`, `docs:`, `test:`).
3. Ensure every PR passes all 5 JePL criteria (`qc_style`, `qc_security`, `qc_coverage`, `qc_functional`, `qc_doc`) inside the isolated ephemeral CI stack without polluting live `stef_net` state:
   ```bash
   docker compose -p stef-sqa -f .sqa/docker-compose.yml up -d --wait \
     && docker compose -p stef-sqa -f .sqa/docker-compose.yml exec -T stef-qa sh -c \
        "ruff check src tests && bandit -c pyproject.toml -r src/stef_twin && pytest --cov -q --tb=short && python -m stef_twin.sim.perf_gate" \
     && docker compose -p stef-sqa -f .sqa/docker-compose.yml down -v
   ```
4. Mandatory thresholds: `ruff` (`0` errors), `bandit` (`0` findings, `0` `#nosec`), `pytest --cov` (`>= 70%` branch+statement coverage, `0` warnings), and `[SvcQC.Per]` (`0` HTTP 5xx, `p95 <= 500 ms`, `pg_stat_activity <= 20`).

## 4. Releases & Versioning

Releases follow **Semantic Versioning 2.0.0** (`MAJOR.MINOR.PATCH`). Every release tag (`vX.Y.Z`) must keep `pyproject.toml`, `CITATION.cff`, `uv.lock`, `src/stef_twin/api/gateway.py`, and `README.md` synchronized.

## 5. Governance & Policies

Contributors and service operators must adhere to the service policies in `docs/policies/` ([Acceptable Use Policy](docs/policies/ACCEPTABLE_USE_POLICY.md), [Terms of Use](docs/policies/TERMS_OF_USE.md), and [Privacy Policy](docs/policies/PRIVACY_POLICY.md)). Report security vulnerabilities privately to the repository maintainers before public disclosure.
