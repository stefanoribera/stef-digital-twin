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

import logging

import adbc_driver_postgresql.dbapi as adbc_pg
import pyarrow as pa

logger = logging.getLogger(__name__)

ARROW_IPC_MEDIA_TYPE = "application/vnd.apache.arrow.stream"


def serialize_arrow_table_to_ipc(arrow_table: pa.Table) -> bytes:
    """Serializa una tabla Apache Arrow a un flujo binario IPC en memoria."""
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, arrow_table.schema) as writer:
        writer.write_table(arrow_table)
    return sink.getvalue().to_pybytes()


class AdbcArrowTransport:
    """Conector de lectura columnar Zero-Copy sobre PostgreSQL 18 mediante ADBC."""

    def __init__(self, conn_uri: str) -> None:
        if not conn_uri or not str(conn_uri).strip():
            raise ValueError("La URI de conexion ADBC no puede estar vacia.")
        self._conn_uri = str(conn_uri).strip()

    def fetch_z_boson_arrow_table(self, limit: int | None = None) -> pa.Table:
        """Extrae masas invariantes resonantes aprovechando idx_physics_events_z_boson_mass."""
        base_sql = (
            "SELECT invariant_mass "
            "FROM public.physics_events "
            "WHERE is_z_boson = TRUE "
            "ORDER BY processed_at DESC"
        )

        with adbc_pg.connect(self._conn_uri) as conn:
            with conn.cursor() as cur:
                if limit is not None:
                    safe_limit = int(limit)
                    if safe_limit <= 0:
                        raise ValueError(f"El limite de filas ADBC debe ser positivo; recibido: {safe_limit}.")
                    cur.execute(f"{base_sql} LIMIT $1", parameters=(int(safe_limit),))
                else:
                    cur.execute(base_sql)
                arrow_table = cur.fetch_arrow_table()

        if arrow_table.num_rows == 0:
            empty_schema = pa.schema([("invariant_mass", pa.float64())])
            return pa.Table.from_arrays([pa.array([], type=pa.float64())], schema=empty_schema)

        return arrow_table

    def stream_z_boson_ipc_bytes(self, limit: int | None = None) -> bytes:
        """Ejecuta la consulta ADBC y empaqueta el resultado como bytes Arrow IPC."""
        try:
            arrow_table = self.fetch_z_boson_arrow_table(limit=limit)
            payload_bytes = serialize_arrow_table_to_ipc(arrow_table)
            logger.info(
                "Flujo ADBC Arrow IPC generado: filas=%d bytes=%d",
                int(arrow_table.num_rows),
                len(payload_bytes),
            )
            return payload_bytes
        except Exception as exc:
            logger.error("Fallo en transporte columnar ADBC: %s", str(exc))
            raise