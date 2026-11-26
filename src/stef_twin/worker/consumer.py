"""Consumidor Tier-2 asincrono por micro-lotes con vectorizacion Polars y PhysicsOracle.

Fisica Relativista y Arquitectura de Alto Rendimiento:
    1. Drenaje FIFO por Micro-Lotes: bloquea sin consumo de CPU mediante BLPOP
       cuando la cola esta vacia y, al despertar, extrae hasta (batch_size - 1)
       eventos adicionales en un solo viaje de red con LPOP count.
    2. Frontera de Confianza Completa: cada mensaje extraido de Redis se valida
       tanto sintacticamente (CollisionPayload) como fisicamente mediante
       PhysicsOracle.evaluate_kinematics antes del calculo matricial.
    3. Estabilidad Numerica IEEE-754: calcula la masa invariante dimuonica
       M = sqrt(2 * pt1 * pt2 * (cosh(d_eta) - cos(d_phi))) aplicando
       clip(lower_bound=0.0) al radicando para evitar NaN por redondeo en pares
       colineales (d_eta ~ 0, d_phi ~ 0) y persiste el lote en una sola
       transaccion pipelined executemany() sobre PostgreSQL 18.
"""

import asyncio
import logging
import math
import signal

import polars as pl
import redis.asyncio as redis
from psycopg_pool import AsyncConnectionPool
from pydantic import ValidationError

from stef_twin.engine.config import (
    DatabaseSettings,
    RedisSettings,
    WorkerSettings,
    configure_logging,
    load_db_settings,
    load_redis_settings,
    load_worker_settings,
)
from stef_twin.engine.knowledge_base import load_knowledge_base_async
from stef_twin.engine.physics_oracle import PhysicsOracle
from stef_twin.engine.schemas import CollisionPayload

logger = logging.getLogger(__name__)

type PhysicsEventRow = tuple[float, float, float, float, float, float, float, bool, str, int | None]

INSERT_PHYSICS_EVENTS_SQL = """
    INSERT INTO public.physics_events (
        pt1, eta1, phi1, pt2, eta2, phi2, invariant_mass, is_z_boson, narrative, resonance_id
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""


def validate_raw_collision_batch(raw_messages: list[str], oracle: PhysicsOracle, worker_id: int = 0) -> list[CollisionPayload]:
    """Revalida sintaxis JSON y limites fisicos LHC/CMS en la frontera Redis."""
    valid_payloads: list[CollisionPayload] = []
    for raw_json in raw_messages:
        try:
            payload = CollisionPayload.model_validate_json(raw_json)
        except ValidationError as exc:
            logger.warning("[Worker %d] Payload sintacticamente invalido descartado (%d errores).", int(worker_id), int(exc.error_count()))
            continue

        decision = oracle.evaluate_kinematics(payload)
        if decision["status"] == "HARD_STOP":
            logger.warning("[Worker %d] Payload rechazado por PhysicsOracle (%s).", int(worker_id), str(decision["code"]))
            continue

        valid_payloads.append(payload)
    return valid_payloads


def compute_dimuon_batch_kinematics(valid_payloads: list[CollisionPayload], oracle: PhysicsOracle) -> list[PhysicsEventRow]:
    """Calcula masa invariante vectorizada en Polars y clasifica resonancias Z0."""
    if not valid_payloads:
        return []

    records = [payload.model_dump() for payload in valid_payloads]
    df = pl.DataFrame(records)

    radicand_expr = (
        2.0
        * pl.col("pt1").cast(pl.Float64)
        * pl.col("pt2").cast(pl.Float64)
        * (
            (pl.col("eta1").cast(pl.Float64) - pl.col("eta2").cast(pl.Float64)).cosh()
            - (pl.col("phi1").cast(pl.Float64) - pl.col("phi2").cast(pl.Float64)).cos()
        )
    ).clip(lower_bound=0.0)

    enriched_df = df.with_columns(invariant_mass=radicand_expr.sqrt())

    rows_to_insert: list[PhysicsEventRow] = []
    for row in enriched_df.iter_rows(named=True):
        raw_mass = row["invariant_mass"]
        if raw_mass is None or not math.isfinite(float(raw_mass)):
            logger.warning("Masa invariante no finita (%r) descartada antes de persistir.", raw_mass)
            continue

        mass_val = float(raw_mass)
        res_decision = oracle.evaluate_resonance(mass_val)
        is_z_boson = bool(res_decision["classification"] == "Z_BOSON_CANDIDATE")
        res_id = res_decision["resonance_id"]

        rows_to_insert.append(
            (
                float(row["pt1"]),
                float(row["eta1"]),
                float(row["phi1"]),
                float(row["pt2"]),
                float(row["eta2"]),
                float(row["phi2"]),
                float(mass_val),
                bool(is_z_boson),
                str(res_decision["narrative"]),
                int(res_id) if res_id is not None else None,
            )
        )
    return rows_to_insert


class PhysicsWorkerPool:
    """Orquestador asincrono Tier-2 con drenaje por micro-lotes y apagado limpio."""

    def __init__(self, worker_cfg: WorkerSettings | None = None, db_cfg: DatabaseSettings | None = None, redis_cfg: RedisSettings | None = None) -> None:
        self._worker_cfg = worker_cfg or load_worker_settings()
        self._db_cfg = db_cfg or load_db_settings()
        self._redis_cfg = redis_cfg or load_redis_settings()
        self.shutdown_event = asyncio.Event()
        self.db_pool = AsyncConnectionPool(self._db_cfg.uri, open=False)
        self.redis_client = redis.Redis(
            host=self._redis_cfg.host,
            port=int(self._redis_cfg.port),
            password=self._redis_cfg.password,
            decode_responses=True,
        )
        self.oracle: PhysicsOracle | None = None

    async def startup(self) -> None:
        """Abre el pool PostgreSQL 18 e hidrata PhysicsOracle en memoria RAM."""
        await self.db_pool.open()
        try:
            snapshot = await load_knowledge_base_async(self.db_pool)
            self.oracle = PhysicsOracle(snapshot)
            logger.info("Pool Tier-2 inicializado: workers=%d batch_size=%d", int(self._worker_cfg.num_workers), int(self._worker_cfg.batch_size))
        except Exception:
            await self.db_pool.close()
            await self.redis_client.aclose()
            raise

    async def shutdown(self) -> None:
        """Cierra de forma determinista los pools de PostgreSQL 18 y Redis."""
        await self.db_pool.close()
        await self.redis_client.aclose()
        logger.info("Conexiones Tier-2 de PostgreSQL 18 y Redis cerradas.")

    async def drain_and_persist_batch(self, worker_id: int = 0) -> int:
        """Extrae un micro-lote FIFO de Redis, vectoriza en Polars y persiste en BD."""
        if self.oracle is None:
            raise RuntimeError("PhysicsWorkerPool no inicializado: invoque startup() antes de consumir.")

        first_item = await self.redis_client.blpop(self._redis_cfg.queue_name, timeout=1.0)
        if not first_item:
            return 0

        raw_messages: list[str] = [str(first_item[1])]
        remaining = int(self._worker_cfg.batch_size) - 1
        if remaining > 0:
            extra_items = await self.redis_client.lpop(self._redis_cfg.queue_name, count=remaining)
            if isinstance(extra_items, list):
                raw_messages.extend(str(item) for item in extra_items)
            elif isinstance(extra_items, str):
                raw_messages.append(extra_items)

        valid_payloads = validate_raw_collision_batch(raw_messages, self.oracle, worker_id=int(worker_id))
        rows_to_insert = compute_dimuon_batch_kinematics(valid_payloads, self.oracle)
        if not rows_to_insert:
            return 0

        async with self.db_pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.executemany(INSERT_PHYSICS_EVENTS_SQL, rows_to_insert)
            await conn.commit()

        z_candidates = sum(1 for row in rows_to_insert if row[7])
        if z_candidates > 0:
            logger.info("[Worker %d] Lote persistido: eventos=%d candidatos_z=%d", int(worker_id), len(rows_to_insert), int(z_candidates))
        return int(len(rows_to_insert))

    async def _worker_loop(self, worker_id: int) -> None:
        """Bucle resiliente con backoff exponencial acotado ante fallos de red."""
        backoff = float(self._worker_cfg.backoff_initial_sec)
        max_backoff = float(self._worker_cfg.backoff_max_sec)

        while not self.shutdown_event.is_set():
            try:
                await self.drain_and_persist_batch(worker_id=int(worker_id))
                backoff = float(self._worker_cfg.backoff_initial_sec)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error("[Worker %d] Fallo operativo en ciclo de computo: %s", int(worker_id), str(exc))
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, max_backoff)

    async def run(self) -> None:
        """Ejecuta el pool paralelo de workers y gestiona drenaje limpio ante SIGTERM."""
        await self.startup()
        workers = [asyncio.create_task(self._worker_loop(i)) for i in range(int(self._worker_cfg.num_workers))]
        try:
            await self.shutdown_event.wait()
            logger.warning("Senal de apagado recibida. Cancelando workers inactivos y drenando transacciones...")
            for task in workers:
                task.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
        finally:
            await self.shutdown()


async def main() -> None:
    """Punto de entrada principal del contenedor stef-worker."""
    configure_logging()
    pool = PhysicsWorkerPool()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, pool.shutdown_event.set)
    await pool.run()


if __name__ == "__main__":
    asyncio.run(main())