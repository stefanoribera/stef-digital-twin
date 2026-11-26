"""Generador vectorizado e ingesta masiva COPY de telemetria sincrotron en PostgreSQL 18.

Mejoras Arquitectonicas sobre src/ingest.py:
    1. Cero DDL en Tiempo de Ejecucion: las tablas e indices cubrientes residen
       exclusivamente en db/ddl/00_core_telemetry_and_i18n.sql.
    2. Cero Numeros Magicos: los limites fisicos del anillo de sensores y el
       rango valido de radiacion (mSv/h) se consultan desde PostgreSQL 18
       (core.fair_dataset_profiles).
    3. Idempotencia por Defecto: sondea public.telemetry en O(1) (LIMIT 1) para
       no duplicar el millon de filas restaurado desde backup.dump salvo que se
       solicite explicitamente force=True.
    4. Streaming de Memoria Constante: transmite filas directamente con
       iter_rows() y conversion escalar explicita int()/float() hacia COPY
       FROM STDIN sin duplicar 1,000,000 de tuplas Python en memoria RAM.
"""

import logging
import math
import os
import secrets
import time
from datetime import datetime, timedelta

import polars as pl
import psycopg

from stef_twin.engine.config import (
    configure_logging,
    load_db_settings,
    parse_positive_float_env,
    parse_positive_int_env,
)

logger = logging.getLogger(__name__)


def fetch_telemetry_bounds(conn_uri: str, profile_code: str = "SYNCHROTRON_RADIATION_TELEMETRY") -> tuple[int, int, float, float]:
    """Consulta cotas dinamicas de sensores y radiacion desde PostgreSQL 18."""
    sql = """
        SELECT sensor_id_min, sensor_id_max, radiation_min_msvh, radiation_max_msvh
        FROM core.fair_dataset_profiles
        WHERE dataset_profile_code = %s AND is_profile_active = TRUE
    """
    with psycopg.connect(str(conn_uri)) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (str(profile_code),))
            row = cur.fetchone()
    if row is None:
        raise RuntimeError(f"Perfil FAIR activo no encontrado en PostgreSQL 18: {profile_code}")
    return int(row[0]), int(row[1]), float(row[2]), float(row[3])


def telemetry_has_rows(conn_uri: str) -> bool:
    """Ejecuta un sondeo O(1) para verificar si public.telemetry ya posee datos."""
    with psycopg.connect(str(conn_uri)) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM public.telemetry LIMIT 1")
            return cur.fetchone() is not None


def generate_telemetry_frame(rows: int, s_min: int, s_max: int, r_min: float, r_max: float, mean: float, std: float, seed: int | None = None) -> pl.DataFrame:
    """Genera lecturas vectorizadas en Polars acotadas al dominio fisico sin depender de NumPy."""
    count = int(rows)
    if count <= 0:
        raise ValueError(f"rows debe ser positivo; recibido: {count}.")

    low_sensor = int(s_min)
    sensor_span = int(s_max) - low_sensor + 1
    base_seed = int(seed) if seed is not None else secrets.randbelow(2_147_483_646) + 1

    origin = datetime(2026, 1, 1, 0, 0, 0)
    timestamps = pl.datetime_range(start=origin, end=origin + timedelta(seconds=count - 1), interval="1s", eager=True)

    idx_series = pl.int_range(0, count, dtype=pl.UInt64, eager=True)
    # Hash vectorizado Rust/Polars + transformada Box-Muller para distribucion Gaussiana sin NumPy
    scale_u64 = float(2**64)
    u1 = (idx_series.hash(seed=base_seed).cast(pl.Float64) / scale_u64).clip(lower_bound=1e-12, upper_bound=1.0 - 1e-12)
    u2 = idx_series.hash(seed=base_seed + 1).cast(pl.Float64) / scale_u64
    sensor_col = (idx_series.hash(seed=base_seed + 2) % sensor_span).cast(pl.Int32) + low_sensor

    box_muller_z = (-2.0 * u1.log()).sqrt() * (2.0 * math.pi * u2).cos()
    radiation_col = (float(mean) + float(std) * box_muller_z).clip(lower_bound=float(r_min), upper_bound=float(r_max))

    return pl.DataFrame(
        {
            "timestamp": timestamps,
            "sensor_id": sensor_col,
            "radiation_level": radiation_col,
        }
    )


def bulk_copy_telemetry(conn_uri: str, df: pl.DataFrame) -> int:
    """Transmite el DataFrame hacia public.telemetry mediante protocolo COPY."""
    if df.is_empty():
        return 0

    copy_sql = 'COPY public.telemetry ("timestamp", sensor_id, radiation_level) FROM STDIN'
    started = time.monotonic()
    with psycopg.connect(str(conn_uri)) as conn:
        with conn.cursor() as cur:
            with cur.copy(copy_sql) as copy_stream:
                for row in df.iter_rows():
                    copy_stream.write_row((row[0], int(row[1]), float(row[2])))
        conn.commit()

    elapsed = time.monotonic() - started
    logger.info("Ingesta COPY completada: filas=%d tiempo_s=%.3f", int(df.height), elapsed)
    return int(df.height)


def run_telemetry_ingestion(num_rows: int | None = None, force: bool = False) -> int:
    """Orquesta verificacion O(1), generacion vectorizada y carga COPY idempotente."""
    db_cfg = load_db_settings()
    if not force and telemetry_has_rows(db_cfg.uri):
        logger.info("public.telemetry ya contiene registros. Se omite re-ingesta (modo idempotente).")
        return 0

    target_rows = int(num_rows) if num_rows is not None else parse_positive_int_env("TELEMETRY_NUM_ROWS", 1000000)
    mean_msvh = parse_positive_float_env("TELEMETRY_MEAN_MSVH", 15.0)
    std_msvh = parse_positive_float_env("TELEMETRY_STD_MSVH", 2.5)

    s_min, s_max, r_min, r_max = fetch_telemetry_bounds(db_cfg.uri)
    logger.info("Generando %d filas de telemetria para sensores [%d..%d]...", target_rows, s_min, s_max)
    df = generate_telemetry_frame(target_rows, s_min, s_max, r_min, r_max, mean_msvh, std_msvh)
    return bulk_copy_telemetry(db_cfg.uri, df)


def main() -> None:
    """Punto de entrada CLI para hidratacion de telemetria sincrotron."""
    configure_logging()
    force_flag = str(os.getenv("TELEMETRY_FORCE_INGEST", "false")).strip().lower() in ("1", "true", "yes")
    run_telemetry_ingestion(force=force_flag)


if __name__ == "__main__":
    main()