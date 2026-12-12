"""Cargador determinista de configuracion y credenciales para stef-twin.

Regla de Seguridad (Fail-Fast):
    Ninguna credencial (PostgreSQL, Redis, X-API-Key) posee valor por defecto.
    Si una variable obligatoria falta o esta vacia, la funcion de carga aborta
    inmediatamente con RuntimeError durante el arranque del contenedor.

Regla de Aislamiento por Capa:
    Las funciones de carga estan segregadas por capa (DB, Redis, API, UI) para
    que Tier-4 (stef-ui) nunca requiera ni conozca credenciales de PostgreSQL
    ni de Redis, y para que la suite Pytest (EOSC D3.1) pueda inyectar entornos
    hermeticos sin efectos secundarios al importar el modulo.
"""

import logging
import os
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import quote

logger = logging.getLogger(__name__)


def default_worker_heartbeat_path() -> str:
    """Devuelve la ruta escribible del latido Tier-2 compatible con contenedores rootless."""
    return str(Path(tempfile.gettempdir()) / "stef_worker_heartbeat")

@dataclass(frozen=True)
class DatabaseSettings:
    """Parametros inmutables de conexion hacia PostgreSQL 18 (Tier-3)."""

    host: str
    port: int
    user: str
    password: str
    dbname: str
    uri: str


@dataclass(frozen=True)
class RedisSettings:
    """Parametros inmutables del broker FIFO Redis (Tier-1)."""

    host: str
    port: int
    password: str
    queue_name: str
    max_queue_depth: int
    stream_name: str = "cms_collisions_stream"
    dlq_stream_name: str = "cms_collisions_dlq"
    consumer_group: str = "stef_compute_workers"
    kb_reload_channel: str = "stef_kb_reload"
    claim_idle_ms: int = 30000
    dlq_max_len: int = 10000


@dataclass(frozen=True)
class ApiSettings:
    """Parametros inmutables de seguridad y localizacion para la pasarela Tier-0."""

    ingest_api_key: str
    max_body_bytes: int
    default_language_iso: str
    adbc_pool_size: int = 4
    adbc_acquire_timeout_sec: float = 5.0
    health_timeout_sec: float = 2.0
    public_base_url: str = ""


@dataclass(frozen=True)
class WorkerSettings:
    """Parametros operativos del pool asincrono de calculo Polars (Tier-2)."""

    num_workers: int
    batch_size: int
    backoff_initial_sec: float
    backoff_max_sec: float
    default_language_iso: str = "es"
    heartbeat_path: str = field(default_factory=default_worker_heartbeat_path)


@dataclass(frozen=True)
class UiSettings:
    """Parametros de enrutamiento HTTP para el terminal pasivo Tier-4."""

    api_url: str
    http_timeout_sec: float


def configure_logging(level_name: str = "INFO") -> None:
    """Configura el registro estandar ASCII con precision al segundo."""
    numeric_level = getattr(logging, str(level_name).upper(), logging.INFO)
    logging.basicConfig(
        level=numeric_level,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )


def require_env(name: str) -> str:
    """Devuelve una variable de entorno obligatoria o aborta el arranque."""
    value = os.getenv(name)
    if value is None or not value.strip():
        raise RuntimeError(
            f"Variable de entorno obligatoria ausente o vacia: {name}. "
            "Definela en .env (ver .env.example). No existe valor por defecto."
        )
    return str(value.strip())


def parse_positive_int_env(name: str, default: int) -> int:
    """Parsea un entero estrictamente positivo desde el entorno."""
    raw = os.getenv(name)
    value = int(default) if raw is None or not raw.strip() else int(raw.strip())
    if value <= 0:
        raise ValueError(f"La variable {name} debe ser un entero positivo; recibido: {value}.")
    return int(value)


def parse_positive_float_env(name: str, default: float) -> float:
    """Parsea un flotante estrictamente positivo desde el entorno."""
    raw = os.getenv(name)
    value = float(default) if raw is None or not raw.strip() else float(raw.strip())
    if value <= 0.0:
        raise ValueError(f"La variable {name} debe ser un numero positivo; recibido: {value}.")
    return float(value)


def build_postgres_uri(host: str, port: int, user: str, password: str, dbname: str) -> str:
    """Construye una URI PostgreSQL RFC 3986 segura para psycopg y ADBC."""
    safe_user = quote(str(user), safe="")
    safe_pass = quote(str(password), safe="")
    safe_db = quote(str(dbname), safe="")
    return f"postgresql://{safe_user}:{safe_pass}@{str(host)}:{int(port)}/{safe_db}"


def load_db_settings() -> DatabaseSettings:
    """Carga credenciales de PostgreSQL 18 y sintetiza la URI escapada."""
    host = str(os.getenv("POSTGRES_HOST", "stef-db")).strip()
    port = parse_positive_int_env("POSTGRES_PORT", 5432)
    user = require_env("POSTGRES_USER")
    password = require_env("POSTGRES_PASSWORD")
    dbname = require_env("POSTGRES_DB")
    uri = build_postgres_uri(host, port, user, password, dbname)
    return DatabaseSettings(host=host, port=port, user=user, password=password, dbname=dbname, uri=uri)


def load_redis_settings() -> RedisSettings:
    """Carga credenciales del broker Redis 8, Streams, DLQ, canal Pub/Sub y contrapresion."""
    host = str(os.getenv("REDIS_HOST", "stef-redis")).strip()
    port = parse_positive_int_env("REDIS_PORT", 6379)
    password = require_env("REDIS_PASSWORD")
    queue_name = str(os.getenv("QUEUE_NAME", "cms_collisions")).strip()
    max_queue_depth = parse_positive_int_env("MAX_QUEUE_DEPTH", 100000)
    stream_name = str(os.getenv("REDIS_STREAM_NAME", "cms_collisions_stream")).strip()
    dlq_stream_name = str(os.getenv("REDIS_DLQ_STREAM_NAME", "cms_collisions_dlq")).strip()
    consumer_group = str(os.getenv("REDIS_CONSUMER_GROUP", "stef_compute_workers")).strip()
    kb_reload_channel = str(os.getenv("REDIS_KB_RELOAD_CHANNEL", "stef_kb_reload")).strip()
    claim_idle_ms = parse_positive_int_env("REDIS_CLAIM_IDLE_MS", 30000)
    dlq_max_len = parse_positive_int_env("REDIS_DLQ_MAX_LEN", 10000)
    return RedisSettings(
        host=host,
        port=port,
        password=password,
        queue_name=queue_name,
        max_queue_depth=max_queue_depth,
        stream_name=stream_name,
        dlq_stream_name=dlq_stream_name,
        consumer_group=consumer_group,
        kb_reload_channel=kb_reload_channel,
        claim_idle_ms=claim_idle_ms,
        dlq_max_len=dlq_max_len,
    )

def load_api_settings() -> ApiSettings:
    """Carga la llave criptografica Tier-0, limites ASGI, pool ADBC y timeout de salud."""
    ingest_api_key = require_env("INGEST_API_KEY")
    max_body_bytes = parse_positive_int_env("MAX_BODY_BYTES", 16384)
    default_language_iso = str(os.getenv("DEFAULT_LANGUAGE_ISO", "es")).strip().lower()
    adbc_pool_size = parse_positive_int_env("ADBC_POOL_SIZE", 4)
    adbc_acquire_timeout_sec = parse_positive_float_env("ADBC_ACQUIRE_TIMEOUT_SEC", 5.0)
    health_timeout_sec = parse_positive_float_env("HEALTH_CHECK_TIMEOUT_SEC", 2.0)
    public_base_url = str(os.getenv("PUBLIC_BASE_URL", "")).strip().rstrip("/")
    if public_base_url and not public_base_url.startswith(("http://", "https://")):
        raise ValueError(f"PUBLIC_BASE_URL debe iniciar con http:// o https://; recibido: {public_base_url}")
    return ApiSettings(
        ingest_api_key=ingest_api_key,
        max_body_bytes=max_body_bytes,
        default_language_iso=default_language_iso,
        adbc_pool_size=adbc_pool_size,
        adbc_acquire_timeout_sec=adbc_acquire_timeout_sec,
        health_timeout_sec=health_timeout_sec,
        public_base_url=public_base_url,
    )


def load_worker_settings() -> WorkerSettings:
    """Carga concurrencia, micro-lotes, idioma T100 y ruta de latido del motor Tier-2."""
    num_workers = parse_positive_int_env("WORKER_COUNT", 4)
    batch_size = parse_positive_int_env("WORKER_BATCH_SIZE", 128)
    backoff_initial_sec = parse_positive_float_env("WORKER_BACKOFF_INITIAL_SEC", 0.5)
    backoff_max_sec = parse_positive_float_env("WORKER_BACKOFF_MAX_SEC", 30.0)
    default_language_iso = str(os.getenv("DEFAULT_LANGUAGE_ISO", "es")).strip().lower()
    heartbeat_path = str(os.getenv("WORKER_HEARTBEAT_PATH", default_worker_heartbeat_path())).strip()
    return WorkerSettings(
        num_workers=num_workers,
        batch_size=batch_size,
        backoff_initial_sec=backoff_initial_sec,
        backoff_max_sec=backoff_max_sec,
        default_language_iso=default_language_iso,
        heartbeat_path=heartbeat_path,
    )


def load_ui_settings() -> UiSettings:
    """Carga la ruta interna Docker DNS hacia Tier-0 sin credenciales DB."""
    api_url = str(os.getenv("API_URL", "http://stef-api:8000")).strip().rstrip("/")
    http_timeout_sec = parse_positive_float_env("UI_HTTP_TIMEOUT_SEC", 10.0)
    return UiSettings(api_url=api_url, http_timeout_sec=http_timeout_sec)