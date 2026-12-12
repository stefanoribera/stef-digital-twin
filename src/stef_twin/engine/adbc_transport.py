"""Transporte columnar Zero-Copy PostgreSQL 18 -> Apache Arrow IPC via ADBC.

Fisica de Sistemas y Desacoplamiento por Capas:
    1. A diferencia de un cursor DB-API tradicional que instancia tuplas Python
       fila por fila (O(N) asignaciones en el heap de CPython + serializacion
       JSON), adbc_driver_postgresql ejecuta internamente el protocolo binario
       COPY de libpq en C++ y ensambla buffers contiguos Apache Arrow Float64.
    2. Este modulo NO importa Polars deliberadamente: permite que la imagen
       Tier-0 (stef-api) transmita flujos Arrow IPC crudos hacia Tier-4
       (stef-ui) sin compilar ni cargar el motor Polars en la pasarela HTTP.
    3. Todas las operaciones son sincronas ('def'): las llamadas C de ADBC
       bloquean el hilo nativo, por lo que FastAPI debe despacharlas a su
       threadpool externo para no inanicionar el bucle de eventos ASGI.
"""

import io
import logging
import queue
import threading
from collections.abc import Iterator
from typing import Any

import adbc_driver_postgresql.dbapi as adbc_pg
import pyarrow as pa

logger = logging.getLogger(__name__)

ARROW_IPC_MEDIA_TYPE = "application/vnd.apache.arrow.stream"
EMPTY_Z_BOSON_SCHEMA = pa.schema([("invariant_mass", pa.float64())])
Z_BOSON_MASS_SQL = (
    "SELECT invariant_mass "
    "FROM public.physics_events "
    "WHERE is_z_boson = TRUE "
    "ORDER BY processed_at DESC"
)


def serialize_arrow_table_to_ipc(arrow_table: pa.Table) -> bytes:
    """Serializa una tabla Apache Arrow a un flujo binario IPC en memoria."""
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, arrow_table.schema) as writer:
        writer.write_table(arrow_table)
    return sink.getvalue().to_pybytes()


class AdbcArrowTransport:
    """Conector de lectura columnar Zero-Copy sobre PostgreSQL 18 mediante ADBC."""

    def __init__(self, conn_uri: str, pool_size: int = 4, acquire_timeout_sec: float = 5.0) -> None:
        if not conn_uri or not str(conn_uri).strip():
            raise ValueError("La URI de conexion ADBC no puede estar vacia.")
        if int(pool_size) <= 0:
            raise ValueError(f"pool_size ADBC debe ser positivo; recibido: {pool_size}.")
        if float(acquire_timeout_sec) <= 0.0:
            raise ValueError(f"acquire_timeout_sec ADBC debe ser positivo; recibido: {acquire_timeout_sec}.")
        self._conn_uri = str(conn_uri).strip()
        self._pool_size = int(pool_size)
        self._acquire_timeout_sec = float(acquire_timeout_sec)
        # Semaforo acotado que impide agotar max_connections=50 en PostgreSQL 18 bajo rafagas HTTP
        self._semaphore = threading.BoundedSemaphore(self._pool_size)
        self._idle_conns: queue.LifoQueue[Any] = queue.LifoQueue(maxsize=self._pool_size)
        self._closed = False
        self._conn_uri = str(conn_uri).strip()

    @staticmethod
    def _resolve_limit(limit: int | None, max_limit: int | None) -> int | None:
        """Valida y acota el limite de filas contra el techo dinamico configurado en PostgreSQL 18."""
        ceiling: int | None = None
        if max_limit is not None:
            ceiling = int(max_limit)
            if ceiling <= 0:
                raise ValueError(f"El techo max_limit ADBC debe ser positivo; recibido: {ceiling}.")
        if limit is None:
            return ceiling
        safe_limit = int(limit)
        if safe_limit <= 0:
            raise ValueError(f"El limite de filas ADBC debe ser positivo; recibido: {safe_limit}.")
        if ceiling is not None and safe_limit > ceiling:
            raise ValueError(f"El limite solicitado ({safe_limit}) excede el maximo permitido ({ceiling}).")
        return safe_limit

    def _acquire_connection(self) -> Any:
        """Obtiene una conexion ADBC reutilizable en modo autocommit respetando el semaforo del pool."""
        if self._closed:
            raise RuntimeError("El pool de transporte ADBC ya se encuentra cerrado.")
        if not self._semaphore.acquire(timeout=self._acquire_timeout_sec):
            raise TimeoutError(
                f"Pool ADBC saturado ({self._pool_size} conexiones activas durante {self._acquire_timeout_sec:.1f}s)."
            )
        try:
            return self._idle_conns.get_nowait()
        except queue.Empty:
            try:
                # autocommit=True evita conexiones retenidas en estado 'idle in transaction'
                return adbc_pg.connect(self._conn_uri, autocommit=True)
            except Exception:
                self._semaphore.release()
                raise

    def _release_connection(self, conn: Any, healthy: bool) -> None:
        """Devuelve una conexion sana al pool LIFO o la cierra descartandola si hubo fallo o aborto."""
        try:
            if healthy and not self._closed:
                try:
                    self._idle_conns.put_nowait(conn)
                    return
                except queue.Full:
                    pass
            try:
                conn.close()
            except Exception as exc:
                logger.warning("Error al cerrar conexion ADBC descartada: %s", str(exc))
        finally:
            self._semaphore.release()
    
    def fetch_z_boson_arrow_table(self, limit: int | None = None, max_limit: int | None = None) -> pa.Table:
        """Extrae masas invariantes resonantes aprovechando idx_physics_events_z_boson_mass."""
        effective_limit = self._resolve_limit(limit, max_limit)
        conn = self._acquire_connection()
        healthy = False
        try:
            with conn.cursor() as cur:
                if effective_limit is not None:
                    cur.execute(f"{Z_BOSON_MASS_SQL} LIMIT $1", parameters=(int(effective_limit),))
                else:
                    cur.execute(Z_BOSON_MASS_SQL)
                arrow_table = cur.fetch_arrow_table()
            healthy = True
        finally:
            self._release_connection(conn, healthy=healthy)

        if arrow_table.num_rows == 0:
            return pa.Table.from_arrays([pa.array([], type=pa.float64())], schema=EMPTY_Z_BOSON_SCHEMA)
        return arrow_table
    
    def iter_z_boson_ipc_chunks(self, limit: int | None = None, max_limit: int | None = None) -> Iterator[bytes]:
        """Emite fragmentos Arrow IPC RecordBatch a RecordBatch sin materializar la tabla completa en RAM."""
        effective_limit = self._resolve_limit(limit, max_limit)
        conn = self._acquire_connection()
        healthy = False
        rows_streamed = 0
        try:
            with conn.cursor() as cur:
                if effective_limit is not None:
                    cur.execute(f"{Z_BOSON_MASS_SQL} LIMIT $1", parameters=(int(effective_limit),))
                else:
                    cur.execute(Z_BOSON_MASS_SQL)
                with cur.fetch_record_batch() as reader:
                    schema = reader.schema if len(reader.schema) > 0 else EMPTY_Z_BOSON_SCHEMA
                    buf = io.BytesIO()
                    # RecordBatchStreamWriter escribe mensajes secuenciales autodelimitados sin punteros de seek
                    with pa.ipc.new_stream(buf, schema) as writer:
                        header_bytes = buf.getvalue()
                        if header_bytes:
                            yield header_bytes
                            buf.seek(0)
                            buf.truncate(0)
                        for batch in reader:
                            rows_streamed += int(batch.num_rows)
                            writer.write_batch(batch)
                            chunk = buf.getvalue()
                            if chunk:
                                yield chunk
                                buf.seek(0)
                                buf.truncate(0)
                    # Al cerrar writer se emite el marcador EOS de 8 bytes del protocolo Arrow IPC Stream
                    trailer_bytes = buf.getvalue()
                    if trailer_bytes:
                        yield trailer_bytes
            healthy = True
            logger.info("Flujo streaming ADBC Arrow IPC completado: filas=%d", int(rows_streamed))
        except Exception as exc:
            logger.error("Fallo en transporte streaming ADBC: %s", str(exc))
            raise
        finally:
            # Si el cliente HTTP aborta a mitad (GeneratorExit), healthy permanece False y la conexion se descarta
            self._release_connection(conn, healthy=healthy)

    def close(self) -> None:
        """Cierra de forma determinista todas las conexiones ADBC inactivas al apagar Tier-0."""
        self._closed = True
        while True:
            try:
                conn = self._idle_conns.get_nowait()
            except queue.Empty:
                break
            try:
                conn.close()
            except Exception as exc:
                logger.warning("Error al cerrar conexion ADBC del pool: %s", str(exc))

    def stream_z_boson_ipc_bytes(self, limit: int | None = None, max_limit: int | None = None) -> bytes:
        """Ensambla en memoria el flujo Arrow IPC reutilizando el generador streaming del pool."""
        payload_bytes = b"".join(self.iter_z_boson_ipc_chunks(limit=limit, max_limit=max_limit))
        logger.info("Flujo ADBC Arrow IPC ensamblado: bytes=%d", len(payload_bytes))
        return payload_bytes