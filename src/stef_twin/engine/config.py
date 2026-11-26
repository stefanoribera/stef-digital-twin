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
from dataclasses import dataclass
from urllib.parse import quote

logger = logging.getLogger(__name__)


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


@dataclass(frozen=True)
class ApiSettings:
    """Parametros inmutables de seguridad y localizacion para la pasarela Tier-0."""

    ingest_api_key: str
    max_body_bytes: int
    default_language_iso: str


@dataclass(frozen=True)
class WorkerSettings:
    """Parametros operativos del pool asincrono de calculo Polars (Tier-2)."""

    num_workers: int
    batch_size: int
    backoff_initial_sec: float
    backoff_max_sec: float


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
    """Carga credenciales del broker Redis y limites de contrapresion FIFO."""
    host = str(os.getenv("REDIS_HOST", "stef-redis")).strip()
    port = parse_positive_int_env("REDIS_PORT", 6379)
    password = require_env("REDIS_PASSWORD")
    queue_name = str(os.getenv("QUEUE_NAME", "cms_collisions")).strip()
    max_queue_depth = parse_positive_int_env("MAX_QUEUE_DEPTH", 100000)
    return RedisSettings(host=host, port=port, password=password, queue_name=queue_name, max_queue_depth=max_queue_depth)


def load_api_settings() -> ApiSettings:
    """Carga la llave criptografica Tier-0 y los limites ASGI de la API."""
    ingest_api_key = require_env("INGEST_API_KEY")
    max_body_bytes = parse_positive_int_env("MAX_BODY_BYTES", 16384)
    default_language_iso = str(os.getenv("DEFAULT_LANGUAGE_ISO", "es")).strip().lower()
    return ApiSettings(
        ingest_api_key=ingest_api_key,
        max_body_bytes=max_body_bytes,
        default_language_iso=default_language_iso,
    )


def load_worker_settings() -> WorkerSettings:
    """Carga los parametros de concurrencia y micro-lotes del motor Tier-2."""
    num_workers = parse_positive_int_env("WORKER_COUNT", 4)
    batch_size = parse_positive_int_env("WORKER_BATCH_SIZE", 128)
    backoff_initial_sec = parse_positive_float_env("WORKER_BACKOFF_INITIAL_SEC", 0.5)
    backoff_max_sec = parse_positive_float_env("WORKER_BACKOFF_MAX_SEC", 30.0)
    return WorkerSettings(
        num_workers=num_workers,
        batch_size=batch_size,
        backoff_initial_sec=backoff_initial_sec,
        backoff_max_sec=backoff_max_sec,
    )


def load_ui_settings() -> UiSettings:
    """Carga la ruta interna Docker DNS hacia Tier-0 sin credenciales DB."""
    api_url = str(os.getenv("API_URL", "http://stef-api:8000")).strip().rstrip("/")
    http_timeout_sec = parse_positive_float_env("UI_HTTP_TIMEOUT_SEC", 10.0)
    return UiSettings(api_url=api_url, http_timeout_sec=http_timeout_sec)