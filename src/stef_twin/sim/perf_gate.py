"""Arnes contenerizado de verificacion de carga y rendimiento (EOSC D3.1 [SvcQC.Per]).

Arquitectura de Validacion No Destructiva:
    1. Ejecuta una rafaga concurrente acotada (asyncio.Semaphore) contra las rutas
       de lectura FAIR JSON-LD, Arrow IPC y sondeo profundo de Tier-0 (stef-api)
       sin inyectar filas sinteticas ni contaminar public.physics_events.
    2. Calcula latencias p50/p95/p99 en milisegundos y contabiliza respuestas 5xx.
    3. Consulta pg_stat_activity en PostgreSQL 18 para verificar saturacion acotada
       de conexiones (<= PERF_MAX_PG_CONNECTIONS) y cero sesiones 'idle in transaction'.
"""

import asyncio
import logging
import math
import os
import time
from dataclasses import dataclass
from typing import Any

import httpx
import psycopg

from stef_twin.engine.config import (
    configure_logging,
    load_db_settings,
    parse_positive_float_env,
    parse_positive_int_env,
)

logger = logging.getLogger(__name__)

_PROBE_PATHS: tuple[str, ...] = (
    "/health/ready",
    "/telemetry/metadata",
    "/telemetry/50",
    "/physics/z-bosons/metadata",
    "/physics/z-bosons?limit=20",
)


@dataclass(frozen=True)
class PerfThresholds:
    """Umbrales SLA inmutables para la puerta de rendimiento EOSC [SvcQC.Per]."""

    max_p95_ms: float = 500.0
    max_pg_conns: int = 20


def compute_percentile_ms(samples_ms: list[float], percentile: float) -> float:
    """Calcula un percentil determinista (0..100) sobre una serie de latencias en ms."""
    if not samples_ms:
        raise ValueError("La muestra de latencias no puede estar vacia.")
    pct = float(percentile)
    if not (0.0 <= pct <= 100.0):
        raise ValueError(f"El percentil debe estar en [0, 100]; recibido: {pct}")
    ordered = sorted(float(val) for val in samples_ms)
    if len(ordered) == 1:
        return ordered[0]
    rank = (pct / 100.0) * (len(ordered) - 1)
    low_idx = math.floor(rank)
    high_idx = math.ceil(rank)
    if low_idx == high_idx:
        return ordered[low_idx]
    weight = rank - low_idx
    return ordered[low_idx] * (1.0 - weight) + ordered[high_idx] * weight


def evaluate_perf_gate(latencies: list[float], codes: list[int], pg_conns: int, pg_idle: int, sla: PerfThresholds) -> dict[str, Any]:
    """Evalua los umbrales SLA EOSC [SvcQC.Per] y devuelve el veredicto estructurado."""
    p50_ms = compute_percentile_ms(latencies, 50.0)
    p95_ms = compute_percentile_ms(latencies, 95.0)
    p99_ms = compute_percentile_ms(latencies, 99.0)
    http_5xx = sum(1 for code in codes if int(code) >= 500 or int(code) == 0)

    failures: list[str] = []
    if http_5xx > 0:
        failures.append(f"HTTP 5xx o fallo de transporte detectado: count={http_5xx}")
    if p95_ms > float(sla.max_p95_ms):
        failures.append(f"Latencia p95 excede umbral: {p95_ms:.2f} ms > {float(sla.max_p95_ms):.2f} ms")
    if int(pg_conns) > int(sla.max_pg_conns):
        failures.append(f"Conexiones PostgreSQL exceden cota: {int(pg_conns)} > {int(sla.max_pg_conns)}")
    if int(pg_idle) > 0:
        failures.append(f"Sesiones PostgreSQL 'idle in transaction' detectadas: {int(pg_idle)}")

    return {
        "passed": len(failures) == 0,
        "requests": int(len(codes)),
        "http_5xx": int(http_5xx),
        "p50_ms": round(p50_ms, 2),
        "p95_ms": round(p95_ms, 2),
        "p99_ms": round(p99_ms, 2),
        "pg_total_conns": int(pg_conns),
        "pg_idle_in_tx": int(pg_idle),
        "failures": failures,
    }


def inspect_pg_activity(db_uri: str) -> tuple[int, int]:
    """Consulta conexiones activas e 'idle in transaction' en pg_stat_activity de PostgreSQL 18."""
    query = (
        "SELECT COUNT(*)::int, "
        "COUNT(*) FILTER (WHERE state = 'idle in transaction')::int "
        "FROM pg_stat_activity WHERE datname = current_database()"
    )
    with psycopg.connect(str(db_uri)) as conn:
        with conn.cursor() as cur:
            cur.execute(query)
            row = cur.fetchone()
    if row is None:
        return 0, 0
    return int(row[0]), int(row[1])


async def execute_single_probe(client: httpx.AsyncClient, semaphore: asyncio.Semaphore, url: str) -> tuple[float, int]:
    """Ejecuta una sonda HTTP acotada por semaforo y devuelve (latencia_ms, codigo_http)."""
    async with semaphore:
        started = time.perf_counter()
        try:
            response = await client.get(str(url))
            elapsed_ms = (time.perf_counter() - started) * 1000.0
            return float(elapsed_ms), int(response.status_code)
        except httpx.HTTPError as exc:
            elapsed_ms = (time.perf_counter() - started) * 1000.0
            logger.error("Fallo de transporte HTTP en sonda [SvcQC.Per] %s: %s", str(url), str(exc))
            return float(elapsed_ms), 0


async def run_perf_gate(base_url: str | None = None, total: int | None = None, conc: int | None = None, sla: PerfThresholds | None = None) -> dict[str, Any]:
    """Ejecuta la rafaga concurrente [SvcQC.Per] sobre Tier-0 y audita PostgreSQL 18."""
    api_url = str(base_url or os.getenv("API_BASE_URL", "http://stef-api:8000")).strip().rstrip("/")
    req_count = int(total) if total is not None else parse_positive_int_env("PERF_TOTAL_REQUESTS", 100)
    conc_limit = int(conc) if conc is not None else parse_positive_int_env("PERF_CONCURRENCY", 10)
    active_sla = sla or PerfThresholds(
        max_p95_ms=parse_positive_float_env("PERF_MAX_P95_MS", 500.0),
        max_pg_conns=parse_positive_int_env("PERF_MAX_PG_CONNECTIONS", 20),
    )
    db_cfg = load_db_settings()

    semaphore = asyncio.Semaphore(int(conc_limit))
    limits = httpx.Limits(max_connections=int(conc_limit), max_keepalive_connections=int(conc_limit))
    timeout = httpx.Timeout(10.0)

    async with httpx.AsyncClient(limits=limits, timeout=timeout) as client:
        tasks = [
            execute_single_probe(client, semaphore, f"{api_url}{_PROBE_PATHS[idx % len(_PROBE_PATHS)]}")
            for idx in range(int(req_count))
        ]
        results = await asyncio.gather(*tasks)

    latencies_ms = [item[0] for item in results]
    status_codes = [item[1] for item in results]
    pg_total_conns, pg_idle_in_tx = inspect_pg_activity(db_cfg.uri)
    verdict = evaluate_perf_gate(latencies_ms, status_codes, pg_total_conns, pg_idle_in_tx, active_sla)
    logger.info(
        "[SvcQC.Per] requests=%d concurrency=%d p50=%.2fms p95=%.2fms p99=%.2fms http_5xx=%d pg_conns=%d idle_in_tx=%d passed=%s",
        verdict["requests"],
        int(conc_limit),
        verdict["p50_ms"],
        verdict["p95_ms"],
        verdict["p99_ms"],
        verdict["http_5xx"],
        verdict["pg_total_conns"],
        verdict["pg_idle_in_tx"],
        verdict["passed"],
    )
    return verdict


async def main() -> None:
    """Punto de entrada CLI para el perfil contenedorizado [SvcQC.Per]."""
    configure_logging()
    verdict = await run_perf_gate()
    if not verdict["passed"]:
        for reason in verdict["failures"]:
            logger.error("[SvcQC.Per] INCUMPLIMIENTO: %s", str(reason))
        raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(main())
