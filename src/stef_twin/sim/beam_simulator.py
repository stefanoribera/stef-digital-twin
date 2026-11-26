"""Simulador asincrono del haz dimuonico CERN CMS con contrapresion HTTP explicita.

Correcciones Arquitectonicas sobre el Monolito Fase 4:
    1. Enrutamiento Interno Docker DNS: sustituye 127.0.0.1:8000 por API_URL
       (http://stef-api:8000/collision) para operar dentro de stef_net.
    2. Autenticacion Tier-0: inyecta la cabecera X-API-Key obligatoria.
    3. Cursor Ciclico Determinista: avanza sobre todo el dataset Dimuon_DoubleMu
       en lugar de repetir indefinidamente las primeras 200 colisiones.
    4. Resiliencia ante Firewall y Contrapresion: distingue HTTP 202 (encolado),
       HTTP 422 (rechazo fisico legitimo de PhysicsOracle cuando |eta| > 2.4) y
       HTTP 503 (cola Redis saturada, respetando la cabecera Retry-After).
"""

import asyncio
import logging
import os
import time

import httpx
import polars as pl

from stef_twin.engine.config import (
    configure_logging,
    load_api_settings,
    load_ui_settings,
    parse_positive_int_env,
)

logger = logging.getLogger(__name__)

KINEMATIC_COLUMNS: tuple[str, ...] = ("pt1", "eta1", "phi1", "pt2", "eta2", "phi2")


def load_dimuon_kinematics(csv_path: str) -> list[dict[str, float]]:
    """Carga el dataset CMS Dimuon y proyecta coordenadas finitas Float64."""
    df = pl.read_csv(str(csv_path)).select(list(KINEMATIC_COLUMNS)).drop_nulls()
    if df.is_empty():
        raise ValueError(f"El archivo CSV {csv_path} no contiene eventos cinematicos validos.")

    events: list[dict[str, float]] = []
    for row in df.iter_rows(named=True):
        events.append({col: float(row[col]) for col in KINEMATIC_COLUMNS})
    return events


def slice_cyclic_batch(events: list[dict[str, float]], cursor: int, batch_size: int) -> tuple[list[dict[str, float]], int]:
    """Extrae un lote contiguo sobre un buffer circular y devuelve el nuevo cursor."""
    total = len(events)
    if total == 0:
        raise ValueError("La lista de eventos cinematicos no puede estar vacia.")
    size = max(1, int(batch_size))
    start = int(cursor) % total
    batch = [events[(start + offset) % total] for offset in range(size)]
    next_cursor = (start + size) % total
    return batch, int(next_cursor)


async def fire_collision_event(client: httpx.AsyncClient, url: str, headers: dict[str, str], payload: dict[str, float], max_retries: int = 3) -> str:
    """Envia una colision a Tier-0 respetando rechazos 422 y contrapresion 503."""
    attempts = max(1, int(max_retries))
    for attempt in range(attempts):
        response = await client.post(str(url), json=payload, headers=headers)
        code = int(response.status_code)
        if code == 202:
            return "QUEUED"
        if code == 422:
            return "REJECTED_ORACLE"
        if code == 503:
            retry_header = response.headers.get("Retry-After", "1")
            wait_sec = float(retry_header) if retry_header.replace(".", "", 1).isdigit() else 1.0
            if attempt < attempts - 1:
                await asyncio.sleep(wait_sec)
                continue
            return "BACKPRESSURE"
        response.raise_for_status()
    return "BACKPRESSURE"


async def dispatch_beam_batch(client: httpx.AsyncClient, url: str, headers: dict[str, str], batch: list[dict[str, float]]) -> dict[str, int]:
    """Dispara un lote concurrente de eventos y agrega los estados de respuesta."""
    tasks = [fire_collision_event(client, url, headers, event) for event in batch]
    outcomes = await asyncio.gather(*tasks)
    return {
        "queued": sum(1 for item in outcomes if item == "QUEUED"),
        "rejected": sum(1 for item in outcomes if item == "REJECTED_ORACLE"),
        "backpressure": sum(1 for item in outcomes if item == "BACKPRESSURE"),
    }


async def run_beam_simulation(csv_path: str | None = None, max_batches: int | None = None) -> dict[str, int]:
    """Ejecuta el flujo continuo o acotado del haz dimuonico hacia stef-api."""
    ui_cfg = load_ui_settings()
    api_cfg = load_api_settings()
    dataset_path = str(csv_path or os.getenv("BEAM_DATASET_PATH", "data/Dimuon_DoubleMu.csv")).strip()
    batch_size = parse_positive_int_env("BEAM_BATCH_SIZE", 200)
    max_conns = parse_positive_int_env("BEAM_MAX_CONNECTIONS", 200)

    collision_url = f"{ui_cfg.api_url}/collision"
    auth_headers = {"X-API-Key": api_cfg.ingest_api_key, "Content-Type": "application/json"}

    logger.info("Cargando dataset dimuonico CMS en RAM desde %s...", dataset_path)
    events = load_dimuon_kinematics(dataset_path)
    logger.info("Dataset cargado: total_eventos=%d destino=%s", len(events), collision_url)

    limits = httpx.Limits(max_connections=int(max_conns), max_keepalive_connections=int(max_conns))
    timeout = httpx.Timeout(float(ui_cfg.http_timeout_sec))

    totals = {"queued": 0, "rejected": 0, "backpressure": 0, "batches": 0}
    cursor = 0

    async with httpx.AsyncClient(limits=limits, timeout=timeout) as client:
        while max_batches is None or totals["batches"] < int(max_batches):
            started = time.monotonic()
            batch, cursor = slice_cyclic_batch(events, cursor, batch_size)
            summary = await dispatch_beam_batch(client, collision_url, auth_headers, batch)
            elapsed = time.monotonic() - started

            totals["queued"] += int(summary["queued"])
            totals["rejected"] += int(summary["rejected"])
            totals["backpressure"] += int(summary["backpressure"])
            totals["batches"] += 1

            logger.info(
                "Lote #%d transmitido en %.3f s: queued=%d rejected=%d backpressure=%d cursor=%d",
                totals["batches"],
                elapsed,
                summary["queued"],
                summary["rejected"],
                summary["backpressure"],
                cursor,
            )

    return totals


async def main() -> None:
    """Punto de entrada CLI para simulacion continua o por lotes acotados."""
    configure_logging()
    raw_limit = os.getenv("BEAM_MAX_BATCHES", "0").strip()
    bounded_batches = int(raw_limit) if raw_limit.isdigit() and int(raw_limit) > 0 else None
    await run_beam_simulation(max_batches=bounded_batches)


if __name__ == "__main__":
    asyncio.run(main())