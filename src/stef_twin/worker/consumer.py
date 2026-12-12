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
import os
import secrets
import signal
import time
from pathlib import Path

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
type StreamEntry = tuple[str, dict[str, str]]
type ValidStreamItem = tuple[str, CollisionPayload]
type DlqEntry = tuple[str, str, str]

INSERT_PHYSICS_EVENTS_SQL = """
    INSERT INTO public.physics_events (
        pt1, eta1, phi1, pt2, eta2, phi2, invariant_mass, is_z_boson, narrative, resonance_id
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
"""

def is_heartbeat_fresh(heartbeat_path: str, max_age_sec: float = 30.0) -> bool:
    """Verifica que el latido del worker exista y se encuentre dentro de la ventana permitida."""
    path = Path(str(heartbeat_path))
    if not path.is_file():
        return False
    try:
        last_beat = float(path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return False
    if not math.isfinite(last_beat):
        return False
    return bool((time.time() - last_beat) <= float(max_age_sec))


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

def partition_stream_entries(entries: list[StreamEntry], oracle: PhysicsOracle, worker_id: int = 0) -> tuple[list[ValidStreamItem], list[DlqEntry]]:
    """Separa entradas del Redis Stream en eventos fisicos validos y registros para Dead-Letter Queue."""
    valid_items: list[ValidStreamItem] = []
    dlq_items: list[DlqEntry] = []

    for entry_id, fields in entries:
        eid = str(entry_id)
        raw_json = str(fields.get("payload", "")) if isinstance(fields, dict) else ""
        if not raw_json:
            logger.warning("[Worker %d] Entrada %s sin campo payload enviada a DLQ.", int(worker_id), eid)
            dlq_items.append((eid, "ERR_MISSING_PAYLOAD", ""))
            continue

        try:
            payload = CollisionPayload.model_validate_json(raw_json)
        except ValidationError as exc:
            logger.warning("[Worker %d] Entrada %s invalida sintacticamente (%d errores) -> DLQ.", int(worker_id), eid, int(exc.error_count()))
            dlq_items.append((eid, "ERR_SCHEMA_VALIDATION", raw_json))
            continue

        decision = oracle.evaluate_kinematics(payload)
        if decision["status"] == "HARD_STOP":
            logger.warning("[Worker %d] Entrada %s rechazada por PhysicsOracle (%s) -> DLQ.", int(worker_id), eid, str(decision["code"]))
            dlq_items.append((eid, str(decision["code"]), raw_json))
            continue

        valid_items.append((eid, payload))

    return valid_items, dlq_items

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
        self._consumer_prefix = f"worker-{os.getpid()}-{secrets.token_hex(4)}"
        self.shutdown_event = asyncio.Event()
        self.db_pool = AsyncConnectionPool(self._db_cfg.uri, open=False)
        self.redis_client = redis.Redis(
            host=self._redis_cfg.host,
            port=int(self._redis_cfg.port),
            password=self._redis_cfg.password,
            decode_responses=True,
        )
        self.oracle: PhysicsOracle | None = None

    def touch_heartbeat(self) -> None:
        """Actualiza atomicamente la marca temporal del latido en disco mediante rename POSIX."""
        target = Path(self._worker_cfg.heartbeat_path)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = target.with_name(f"{target.name}.tmp")
        tmp_path.write_text(f"{time.time():.3f}\n", encoding="utf-8")
        tmp_path.replace(target)

    async def ensure_consumer_group(self) -> None:
        """Crea de forma idempotente el Consumer Group desde id=0 (MKSTREAM) sin omitir eventos previos."""
        try:
            await self.redis_client.xgroup_create(
                name=str(self._redis_cfg.stream_name),
                groupname=str(self._redis_cfg.consumer_group),
                id="0",
                mkstream=True,
            )
            logger.info(
                "Consumer Group Redis 8 creado: stream=%s group=%s",
                str(self._redis_cfg.stream_name),
                str(self._redis_cfg.consumer_group),
            )
        except redis.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    async def reload_knowledge_base(self) -> None:
        """Recarga atomicamente PhysicsOracle en RAM tras notificacion Pub/Sub de Tier-0."""
        new_snapshot = await load_knowledge_base_async(self.db_pool)
        if self.oracle is None:
            self.oracle = PhysicsOracle(new_snapshot, default_language_iso=self._worker_cfg.default_language_iso)
        else:
            self.oracle.update_snapshot(new_snapshot)
        logger.info("Base de Conocimiento Tier-2 recargada en RAM tras senal Pub/Sub.")

    async def startup(self) -> None:
        """Abre el pool PostgreSQL 18, registra el Consumer Group Redis 8 e hidrata PhysicsOracle."""
        await self.db_pool.open()
        try:
            snapshot = await load_knowledge_base_async(self.db_pool)
            self.oracle = PhysicsOracle(snapshot, default_language_iso=self._worker_cfg.default_language_iso)
            await self.ensure_consumer_group()
            self.touch_heartbeat()
            logger.info(
                "Pool Tier-2 inicializado: workers=%d batch_size=%d lang=%s stream=%s",
                int(self._worker_cfg.num_workers),
                int(self._worker_cfg.batch_size),
                str(self._worker_cfg.default_language_iso),
                str(self._redis_cfg.stream_name),
            )
        except Exception:
            await self.db_pool.close()
            await self.redis_client.aclose()
            raise

    async def shutdown(self) -> None:
        """Cierra de forma determinista los pools de PostgreSQL 18 y Redis y purga el latido."""
        await self.db_pool.close()
        await self.redis_client.aclose()
        Path(self._worker_cfg.heartbeat_path).unlink(missing_ok=True)
        logger.info("Conexiones Tier-2 de PostgreSQL 18 y Redis cerradas.")

    async def _process_stream_entries(self, entries: list[StreamEntry], worker_id: int = 0) -> int:
        """Persiste eventos validos en PostgreSQL 18 antes de enrutar DLQ y confirmar XACK+XDEL."""
        if self.oracle is None:
            raise RuntimeError("PhysicsWorkerPool no inicializado: invoque startup() antes de consumir.")

        valid_items, dlq_items = partition_stream_entries(entries, self.oracle, worker_id=int(worker_id))
        rows_to_insert = compute_dimuon_batch_kinematics([item[1] for item in valid_items], self.oracle)

        # Persistencia transaccional ANTES de XACK: si PostgreSQL falla, PEL retiene las entradas intactas
        if rows_to_insert:
            async with self.db_pool.connection() as conn:
                async with conn.cursor() as cur:
                    await cur.executemany(INSERT_PHYSICS_EVENTS_SQL, rows_to_insert)
                await conn.commit()

        entry_ids = [str(entry_id) for entry_id, _ in entries]
        async with self.redis_client.pipeline(transaction=True) as pipe:
            for origin_id, reason_code, raw_payload in dlq_items:
                pipe.xadd(
                    str(self._redis_cfg.dlq_stream_name),
                    {
                        "origin_id": str(origin_id),
                        "reason": str(reason_code),
                        "raw_payload": str(raw_payload),
                    },
                    maxlen=int(self._redis_cfg.dlq_max_len),
                    approximate=True,
                )
            pipe.xack(str(self._redis_cfg.stream_name), str(self._redis_cfg.consumer_group), *entry_ids)
            pipe.xdel(str(self._redis_cfg.stream_name), *entry_ids)
            await pipe.execute()

        z_candidates = sum(1 for row in rows_to_insert if row[7])
        if z_candidates > 0 or dlq_items:
            logger.info(
                "[Worker %d] Lote Stream confirmado: persistidos=%d candidatos_z=%d dlq=%d",
                int(worker_id),
                len(rows_to_insert),
                int(z_candidates),
                len(dlq_items),
            )
        return int(len(rows_to_insert))

    async def reclaim_stale_entries(self, worker_id: int = 0) -> int:
        """Reclama mediante XAUTOCLAIM entradas pendientes en PEL tras caida de otro consumidor."""
        if self.oracle is None:
            raise RuntimeError("PhysicsWorkerPool no inicializado: invoque startup() antes de reclamar.")

        consumer_name = f"{self._consumer_prefix}-{int(worker_id)}"
        raw_result = await self.redis_client.xautoclaim(
            name=str(self._redis_cfg.stream_name),
            groupname=str(self._redis_cfg.consumer_group),
            consumername=consumer_name,
            min_idle_time=int(self._redis_cfg.claim_idle_ms),
            start_id="0-0",
            count=int(self._worker_cfg.batch_size),
        )
        claimed_raw = raw_result[1] if isinstance(raw_result, (list, tuple)) and len(raw_result) >= 2 else []
        claimed: list[StreamEntry] = [(str(eid), fields) for eid, fields in claimed_raw if isinstance(fields, dict)]
        if not claimed:
            return 0
        logger.warning("[Worker %d] Reclamados %d eventos pendientes tras fallo previo (XAUTOCLAIM).", int(worker_id), len(claimed))
        return await self._process_stream_entries(claimed, worker_id=int(worker_id))

    async def drain_and_persist_batch(self, worker_id: int = 0) -> int:
        """Extrae un micro-lote del Redis 8 Stream via XREADGROUP y confirma solo tras commit en BD."""
        if self.oracle is None:
            raise RuntimeError("PhysicsWorkerPool no inicializado: invoque startup() antes de consumir.")

        consumer_name = f"{self._consumer_prefix}-{int(worker_id)}"
        try:
            response = await self.redis_client.xreadgroup(
                groupname=str(self._redis_cfg.consumer_group),
                consumername=consumer_name,
                streams={str(self._redis_cfg.stream_name): ">"},
                count=int(self._worker_cfg.batch_size),
                block=1000,
            )
        except redis.ResponseError as exc:
            if "NOGROUP" in str(exc):
                await self.ensure_consumer_group()
                return 0
            raise

        if not response:
            return 0
        entries: list[StreamEntry] = [(str(eid), fields) for eid, fields in response[0][1] if isinstance(fields, dict)]
        if not entries:
            return 0
        return await self._process_stream_entries(entries, worker_id=int(worker_id))

    async def _kb_reload_listener(self) -> None:
        """Escucha senales Pub/Sub de recarga KB desde Tier-0 para mantener paridad de reglas en RAM."""
        channel = str(self._redis_cfg.kb_reload_channel)
        pubsub = self.redis_client.pubsub()
        await pubsub.subscribe(channel)
        try:
            while not self.shutdown_event.is_set():
                try:
                    message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                    if message is not None and str(message.get("data", "")) == "reload":
                        await self.reload_knowledge_base()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.error("Fallo en suscriptor Pub/Sub de recarga KB: %s", str(exc))
                    await asyncio.sleep(float(self._worker_cfg.backoff_initial_sec))
        finally:
            try:
                await pubsub.unsubscribe(channel)
                await pubsub.aclose()
            except Exception as exc:
                logger.warning("Error al cerrar suscriptor Pub/Sub Tier-2: %s", str(exc))

    async def _worker_loop(self, worker_id: int) -> None:
        """Bucle resiliente con consumo XREADGROUP, recuperacion XAUTOCLAIM y latido sano."""
        backoff = float(self._worker_cfg.backoff_initial_sec)
        max_backoff = float(self._worker_cfg.backoff_max_sec)
        reclaim_interval_sec = max(1.0, float(self._redis_cfg.claim_idle_ms) / 1000.0)
        last_reclaim = time.monotonic()

        while not self.shutdown_event.is_set():
            try:
                await self.drain_and_persist_batch(worker_id=int(worker_id))
                if int(worker_id) == 0 and (time.monotonic() - last_reclaim) >= reclaim_interval_sec:
                    await self.reclaim_stale_entries(worker_id=0)
                    last_reclaim = time.monotonic()
                self.touch_heartbeat()
                backoff = float(self._worker_cfg.backoff_initial_sec)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.error("[Worker %d] Fallo operativo en ciclo de computo: %s", int(worker_id), str(exc))
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2.0, max_backoff)

    async def run(self) -> None:
        """Ejecuta el pool paralelo, escucha recargas KB y drena cooperativamente ante SIGTERM."""
        await self.startup()
        tasks = [asyncio.create_task(self._worker_loop(i)) for i in range(int(self._worker_cfg.num_workers))]
        tasks.append(asyncio.create_task(self._kb_reload_listener()))
        try:
            await self.shutdown_event.wait()
            logger.warning("Senal de apagado recibida. Drenando lotes en vuelo cooperativamente (max 10s)...")
            try:
                await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=10.0)
            except TimeoutError:
                logger.warning("Tiempo de drenaje excedido; cancelando tareas residuales.")
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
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