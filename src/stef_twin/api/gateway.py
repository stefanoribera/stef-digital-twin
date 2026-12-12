"""Pasarela Tier-0 FastAPI con Firewall PhysicsOracle, ADBC Zero-Copy y FAIR JSON-LD.

Arquitectura de Cinco Capas y Cumplimiento EOSC-Synergy:
    1. Seguridad ASGI (D3.1 [QC.Sec]): BodySizeLimitMiddleware corta flujos
       excesivos antes de asignar memoria JSON; require_api_key verifica la
       llave de ingesta en tiempo constante (secrets.compare_digest); el
       manejador 422 suprime la reflexion de entradas NaN/Infinity.
    2. Contrapresion Atomica FIFO: script Lua (_PUSH_IF_SPACE_LUA) ejecuta
       LLEN + RPUSH en un solo paso atomico sobre Redis para garantizar orden
       FIFO real junto al consumidor BLPOP/LPOP de Tier-2.
    3. Interoperabilidad FAIR (D3.3 / FAIRsFAIR): GET /telemetry/{sensor_id}
       emite JSON-LD completo con URI persistente, licencia SPDX/CC, autoria y
       procedencia desde PostgreSQL 18; GET /physics/z-bosons adjunta cabeceras
       RFC 8288 Link sobre el flujo binario Apache Arrow IPC.
"""

import asyncio
import logging
import secrets
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from http import HTTPStatus
from typing import Annotated, Any

import redis.asyncio as redis
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request, Response, Security
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.security import APIKeyHeader
from psycopg_pool import AsyncConnectionPool

from stef_twin.api.middleware import BodySizeLimitMiddleware
from stef_twin.engine.adbc_transport import ARROW_IPC_MEDIA_TYPE, AdbcArrowTransport
from stef_twin.engine.config import (
    ApiSettings,
    RedisSettings,
    configure_logging,
    load_api_settings,
    load_db_settings,
    load_redis_settings,
    parse_positive_int_env,
)
from stef_twin.engine.knowledge_base import FairDatasetProfile, load_knowledge_base_async
from stef_twin.engine.physics_oracle import PhysicsOracle
from stef_twin.engine.schemas import (
    CollisionPayload,
    CollisionQueuedResponse,
    HealthStatusResponse,
    LivenessStatusResponse,
    TelemetryBoundsMetadata,
)

logger = logging.getLogger(__name__)

# Script Lua atomico sobre Redis 8 Streams: verifica XLEN y ejecuta XADD en un solo paso
# indivisible para aplicar contrapresion HTTP 503 sin condiciones de carrera.
_PUSH_IF_SPACE_LUA = """
local current_len = redis.call('XLEN', KEYS[1])
if current_len >= tonumber(ARGV[2]) then
  return 0
end
redis.call('XADD', KEYS[1], '*', 'payload', ARGV[1])
return current_len + 1
"""

_API_KEY_HEADER = APIKeyHeader(name="X-API-Key", auto_error=False)
JSONLD_MEDIA_TYPE = "application/ld+json"
JSON_MEDIA_TYPE = "application/json"
router = APIRouter()


def _parse_accept_qvalue(params: list[str]) -> float:
    """Extrae el factor de calidad q=[0.0, 1.0] de una clausula HTTP Accept."""
    for param in params:
        key, sep, val = param.strip().partition("=")
        if sep and key.strip().lower() == "q":
            try:
                q_val = float(val.strip())
            except ValueError:
                return 0.0
            return max(0.0, min(1.0, q_val))
    return 1.0


def negotiate_jsonld_media_type(request: Request) -> str:
    """Negocia application/ld+json o application/json segun cabecera HTTP Accept (EOSC D3.3 Tabla 2)."""
    raw_accept = request.headers.get("accept", "").strip()
    if not raw_accept:
        return JSONLD_MEDIA_TYPE

    best_ld = -1.0
    best_json = -1.0
    best_wildcard = -1.0
    for item in raw_accept.split(","):
        parts = [p.strip() for p in item.split(";") if p.strip()]
        if not parts:
            continue
        mime = parts[0].lower()
        q_val = _parse_accept_qvalue(parts[1:])
        if q_val <= 0.0:
            continue
        if mime == JSONLD_MEDIA_TYPE:
            best_ld = max(best_ld, q_val)
        elif mime == JSON_MEDIA_TYPE:
            best_json = max(best_json, q_val)
        elif mime in ("application/*", "*/*"):
            best_wildcard = max(best_wildcard, q_val)

    if best_ld >= 0.0 and best_ld >= best_json:
        return JSONLD_MEDIA_TYPE
    if best_json >= 0.0 and best_json > best_ld:
        return JSON_MEDIA_TYPE
    if best_wildcard >= 0.0:
        return JSONLD_MEDIA_TYPE
    raise HTTPException(
        status_code=int(HTTPStatus.NOT_ACCEPTABLE),
        detail="Tipo de medio no soportado. Use application/ld+json o application/json.",
    )


def resolve_persistent_uri(template: str, request: Request, public_base_url: str, sensor_id: int | None = None, fallback_path: str | None = None) -> str:
    """Resuelve el identificador persistente (PID/URL) con PUBLIC_BASE_URL o URL base de peticion."""
    raw_template = str(template).strip()
    if sensor_id is not None:
        resolved = raw_template.format(sensor_id=int(sensor_id))
    elif "{sensor_id}" in raw_template and fallback_path:
        resolved = str(fallback_path)
    else:
        resolved = raw_template

    if resolved.startswith(("http://", "https://")):
        return resolved

    base = str(public_base_url).strip().rstrip("/") or str(request.base_url).rstrip("/")
    path = resolved if resolved.startswith("/") else f"/{resolved}"
    return f"{base}{path}"


def build_fair_jsonld_payload(profile: FairDatasetProfile, persistent_uri: str, variable_name: str, dataset_title: str, date_modified: str) -> dict[str, Any]:
    """Construye el grafo JSON-LD canonico FAIRsFAIR (D3.3) compartido entre endpoints."""
    variable_measured: dict[str, Any] = {
        "@type": "PropertyValue",
        "name": str(variable_name),
        "unitText": str(profile.measurement_unit_text),
        "unitCode": str(profile.measurement_unit_code),
    }
    if profile.unit_uri:
        variable_measured["unitUri"] = str(profile.unit_uri)

    payload: dict[str, Any] = {
        "@context": str(profile.jsonld_context_url),
        "@type": str(profile.jsonld_dataset_type),
        "@id": str(persistent_uri),
        "identifier": str(persistent_uri),
        "name": str(dataset_title),
        "description": str(profile.dataset_description),
        "license": str(profile.license_url),
        "isAccessibleForFree": True,
        "dateModified": str(date_modified),
        "creator": {"@type": "Organization", "name": str(profile.creator_name)},
        "publisher": {"@type": "Organization", "name": str(profile.publisher_name)},
        "keywords": list(profile.keywords),
        "measurementTechnique": str(profile.provenance_statement),
        "variableMeasured": variable_measured,
    }
    if profile.date_published is not None:
        payload["datePublished"] = (
            profile.date_published.isoformat()
            if hasattr(profile.date_published, "isoformat")
            else str(profile.date_published)
        )
    if profile.source_dataset_doi:
        payload["isBasedOn"] = str(profile.source_dataset_doi)
    return payload

def prepend_stream_chunk(first_chunk: bytes, remainder: Iterator[bytes]) -> Iterator[bytes]:
    """Emite el primer fragmento pre-validado y garantiza cierre determinista del generador ADBC."""
    try:
        if first_chunk:
            yield first_chunk
        yield from remainder
    finally:
        close_fn = getattr(remainder, "close", None)
        if callable(close_fn):
            close_fn()

async def probe_postgres_ready(db_pool: AsyncConnectionPool, timeout_sec: float) -> bool:
    """Ejecuta un sondeo activo SELECT 1 acotado en tiempo sobre PostgreSQL 18."""
    try:
        async with asyncio.timeout(float(timeout_sec)):
            async with db_pool.connection() as conn:
                async with conn.cursor() as cur:
                    await cur.execute("SELECT 1")
                    row = await cur.fetchone()
        return bool(row is not None and int(row[0]) == 1)
    except Exception as exc:
        logger.warning("Sondeo de disponibilidad PostgreSQL 18 fallido: %s", str(exc))
        return False

async def probe_redis_ready(redis_client: redis.Redis, timeout_sec: float) -> bool:
    """Ejecuta un sondeo activo PING acotado en tiempo sobre el broker Redis."""
    try:
        async with asyncio.timeout(float(timeout_sec)):
            pong = await redis_client.ping()
        return bool(pong)
    except Exception as exc:
        logger.warning("Sondeo de disponibilidad Redis fallido: %s", str(exc))
        return False

def resolve_request_language(request: Request, fallback_iso: str) -> str:
    """Extrae el codigo ISO 639-1 primario desde Accept-Language o usa el respaldo."""
    raw_header = request.headers.get("accept-language", "")
    if not raw_header.strip():
        return str(fallback_iso)
    primary_tag = raw_header.split(",", 1)[0].strip().split("-", 1)[0].strip().lower()
    return primary_tag if len(primary_tag) == 2 and primary_tag.isalpha() else str(fallback_iso)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Inicializa pools asincronos e hidrata PhysicsOracle en RAM antes de servir."""
    if getattr(app.state, "skip_lifespan_io", False):
        yield
        return

    configure_logging()
    logger.info("Iniciando pasarela Tier-0 stef-twin...")

    db_cfg = load_db_settings()
    redis_cfg = load_redis_settings()
    api_cfg = load_api_settings()

    db_pool = AsyncConnectionPool(db_cfg.uri, open=False)
    redis_pool = redis.BlockingConnectionPool(
        host=redis_cfg.host,
        port=int(redis_cfg.port),
        password=redis_cfg.password,
        decode_responses=True,
        max_connections=64,
        timeout=5.0,
        socket_timeout=5.0,
        socket_connect_timeout=5.0,
    )
    redis_client = redis.Redis(connection_pool=redis_pool)
    adbc_transport: AdbcArrowTransport | None = None

    await db_pool.open()
    try:
        snapshot = await load_knowledge_base_async(db_pool)
        adbc_transport = AdbcArrowTransport(
            db_cfg.uri,
            pool_size=int(api_cfg.adbc_pool_size),
            acquire_timeout_sec=float(api_cfg.adbc_acquire_timeout_sec),
        )
        app.state.db_pool = db_pool
        app.state.redis_client = redis_client
        app.state.redis_settings = redis_cfg
        app.state.api_settings = api_cfg
        app.state.oracle = PhysicsOracle(snapshot, default_language_iso=api_cfg.default_language_iso)
        app.state.adbc_transport = adbc_transport
        logger.info("Pasarela Tier-0 operativa con Base de Conocimiento en O(1) RAM y pool ADBC acotado.")
        yield
    finally:
        logger.info("Cerrando pools ADBC, PostgreSQL 18 y Redis...")
        if adbc_transport is not None:
            adbc_transport.close()
        await db_pool.close()
        await redis_client.aclose()


async def validation_error_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
    """Devuelve HTTP 422 sin reflejar entradas NaN/Infinity que rompen json.dumps."""
    sanitized_errors = [
        {"loc": list(err["loc"]), "msg": str(err["msg"]), "type": str(err["type"])}
        for err in exc.errors()
    ]
    return JSONResponse(
        status_code=int(HTTPStatus.UNPROCESSABLE_ENTITY),
        content={"detail": sanitized_errors},
    )


async def require_api_key(request: Request, api_key: Annotated[str | None, Security(_API_KEY_HEADER)] = None) -> None:
    """Valida X-API-Key en tiempo constante para neutralizar ataques de temporizacion."""
    api_cfg: ApiSettings = request.app.state.api_settings
    expected_bytes = api_cfg.ingest_api_key.encode("utf-8")
    provided_bytes = (api_key or "").encode("utf-8")
    if not secrets.compare_digest(provided_bytes, expected_bytes):
        raise HTTPException(
            status_code=int(HTTPStatus.UNAUTHORIZED),
            detail="Llave de API ausente o invalida.",
            headers={"WWW-Authenticate": "X-API-Key"},
        )

@router.get("/health/live", response_model=LivenessStatusResponse, summary="Vitalidad ASGI Tier-0 (Kubernetes livenessProbe)")
async def liveness_check() -> LivenessStatusResponse:
    """Confirma vitalidad del bucle ASGI sin acoplarse a caidas transitorias de estado."""
    return LivenessStatusResponse(status="alive")

@router.get("/health", response_model=HealthStatusResponse, summary="Estado operativo Tier-0 (EOSC SvcQC.Mon)")
@router.get("/health/ready", response_model=HealthStatusResponse, summary="Disponibilidad profunda Tier-0 (Kubernetes readinessProbe)")
async def health_check(request: Request) -> HealthStatusResponse | JSONResponse:
    """Sondea activamente PostgreSQL 18 y Redis ademas de la hidratacion en RAM."""
    oracle: PhysicsOracle = request.app.state.oracle
    db_pool: AsyncConnectionPool = request.app.state.db_pool
    redis_client: redis.Redis = request.app.state.redis_client
    api_cfg: ApiSettings = request.app.state.api_settings

    timeout_sec = float(api_cfg.health_timeout_sec)
    pg_ready, redis_ready = await asyncio.gather(
        probe_postgres_ready(db_pool, timeout_sec),
        probe_redis_ready(redis_client, timeout_sec),
    )

    snap = oracle.snapshot
    i18n_count = sum(len(templates) for templates in snap.i18n_templates.values())
    is_healthy = bool(pg_ready and redis_ready and snap.is_ready())
    payload = HealthStatusResponse(
        status="operational" if is_healthy else "degraded",
        guardrails_loaded=int(len(snap.guardrails)),
        resonances_loaded=int(len(snap.resonances)),
        i18n_templates_loaded=int(i18n_count),
        fair_profiles_loaded=int(len(snap.fair_profiles)),
        postgres_ready=bool(pg_ready),
        redis_ready=bool(redis_ready),
    )
    if not is_healthy:
        return JSONResponse(status_code=int(HTTPStatus.SERVICE_UNAVAILABLE), content=payload.model_dump())
    return payload


@router.post("/collision", response_model=CollisionQueuedResponse, status_code=int(HTTPStatus.ACCEPTED), dependencies=[Depends(require_api_key)])
async def ingest_collision(payload: CollisionPayload, request: Request) -> CollisionQueuedResponse:
    """Evalua cinematica LHC/CMS en O(1) RAM y encola atomicamente en Redis FIFO."""
    oracle: PhysicsOracle = request.app.state.oracle
    api_cfg: ApiSettings = request.app.state.api_settings
    redis_cfg: RedisSettings = request.app.state.redis_settings
    redis_client: redis.Redis = request.app.state.redis_client

    lang = resolve_request_language(request, api_cfg.default_language_iso)
    decision = oracle.evaluate_kinematics(payload, language_iso=lang)
    if decision["status"] == "HARD_STOP":
        raise HTTPException(
            status_code=int(HTTPStatus.UNPROCESSABLE_ENTITY),
            detail=str(decision["reason"]),
        )

    sat_msg = oracle.snapshot.resolve_message(
        "ERR_QUEUE_SATURATED",
        {"max_depth": int(redis_cfg.max_queue_depth)},
        language_iso=lang,
    )
    try:
        queue_depth = await redis_client.eval(
            _PUSH_IF_SPACE_LUA,
            1,
            str(redis_cfg.stream_name),
            str(payload.model_dump_json()),
            str(int(redis_cfg.max_queue_depth)),
        )
    except redis.RedisError as exc:
        logger.warning("Contrapresion o saturacion temporal de pool Redis: %s", str(exc))
        raise HTTPException(
            status_code=int(HTTPStatus.SERVICE_UNAVAILABLE),
            detail=sat_msg,
            headers={"Retry-After": "1"},
        ) from exc

    if not queue_depth:
        raise HTTPException(
            status_code=int(HTTPStatus.SERVICE_UNAVAILABLE),
            detail=sat_msg,
            headers={"Retry-After": "1"},
        )

    return CollisionQueuedResponse(status="queued", queue_depth=int(queue_depth))

@router.get("/telemetry/metadata", summary="Descriptor JSON-LD FAIR y cotas dinamicas de sensores (EOSC D3.3)")
async def get_telemetry_metadata(request: Request) -> Response:
    """Expone metadatos FAIR y rangos de sensores desde PostgreSQL 18 para eliminar numeros magicos en Tier-4."""
    media_type = negotiate_jsonld_media_type(request)
    oracle: PhysicsOracle = request.app.state.oracle
    api_cfg: ApiSettings = request.app.state.api_settings
    try:
        profile = oracle.get_fair_profile("SYNCHROTRON_RADIATION_TELEMETRY")
    except RuntimeError as exc:
        raise HTTPException(status_code=int(HTTPStatus.INTERNAL_SERVER_ERROR), detail=str(exc)) from exc

    bounds = TelemetryBoundsMetadata(
        sensor_id_min=int(profile.sensor_id_min),
        sensor_id_max=int(profile.sensor_id_max),
        radiation_min_msvh=float(profile.radiation_min_msvh),
        radiation_max_msvh=float(profile.radiation_max_msvh),
        query_row_limit=int(profile.query_row_limit),
    )
    persistent_uri = resolve_persistent_uri(
        profile.persistent_id_uri_template,
        request,
        api_cfg.public_base_url,
        fallback_path="/telemetry/metadata",
    )
    now_iso = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    payload = build_fair_jsonld_payload(profile, persistent_uri, "radiation_level", str(profile.dataset_title_template), now_iso)
    payload["sensorBounds"] = bounds.model_dump()
    return JSONResponse(status_code=int(HTTPStatus.OK), content=payload, media_type=media_type, headers={"Vary": "Accept"})

@router.get("/telemetry/{sensor_id}", summary="Telemetria reciente con metadatos FAIR JSON-LD (EOSC D3.3)")
async def get_telemetry(sensor_id: int, request: Request) -> Response:
    """Recupera lecturas mediante Index-Only Scan y las envuelve en JSON-LD FAIRsFAIR."""
    media_type = negotiate_jsonld_media_type(request)
    oracle: PhysicsOracle = request.app.state.oracle
    api_cfg: ApiSettings = request.app.state.api_settings
    db_pool: AsyncConnectionPool = request.app.state.db_pool

    profile = oracle.snapshot.fair_profiles.get("SYNCHROTRON_RADIATION_TELEMETRY")
    if profile is None:
        raise HTTPException(status_code=int(HTTPStatus.INTERNAL_SERVER_ERROR), detail="Perfil FAIR no disponible.")

    sid = int(sensor_id)
    if sid < profile.sensor_id_min:
        return JSONResponse(
            status_code=int(HTTPStatus.UNPROCESSABLE_ENTITY),
            content={
                "detail": [
                    {
                        "loc": ["path", "sensor_id"],
                        "msg": f"Input should be greater than or equal to {profile.sensor_id_min}",
                        "type": "greater_than_equal",
                    }
                ]
            },
        )
    if sid > profile.sensor_id_max:
        return JSONResponse(
            status_code=int(HTTPStatus.UNPROCESSABLE_ENTITY),
            content={
                "detail": [
                    {
                        "loc": ["path", "sensor_id"],
                        "msg": f"Input should be less than or equal to {profile.sensor_id_max}",
                        "type": "less_than_equal",
                    }
                ]
            },
        )

    query = (
        'SELECT "timestamp", radiation_level '
        "FROM public.telemetry "
        'WHERE sensor_id = %s ORDER BY "timestamp" DESC LIMIT %s'
    )
    async with db_pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(query, (int(sid), int(profile.query_row_limit)))
            records = await cur.fetchall()

    if not records:
        lang = resolve_request_language(request, api_cfg.default_language_iso)
        not_found_msg = oracle.snapshot.resolve_message("ERR_SENSOR_NOT_FOUND", {"sensor_id": int(sid)}, lang)
        raise HTTPException(status_code=int(HTTPStatus.NOT_FOUND), detail=not_found_msg)

    persistent_uri = resolve_persistent_uri(profile.persistent_id_uri_template, request, api_cfg.public_base_url, sensor_id=int(sid))
    dataset_title = profile.dataset_title_template.format(sensor_id=int(sid))
    latest_ts = records[0][0]
    date_modified = latest_ts.isoformat() if hasattr(latest_ts, "isoformat") else str(latest_ts)
    observations: list[dict[str, Any]] = []
    for row in records:
        obs: dict[str, Any] = {
            "@type": "Observation",
            "observationDate": str(row[0].isoformat() if hasattr(row[0], "isoformat") else row[0]),
            "value": float(row[1]),
            "unitText": str(profile.measurement_unit_text),
            "unitCode": str(profile.measurement_unit_code),
        }
        if profile.unit_uri:
            obs["unitUri"] = str(profile.unit_uri)
        observations.append(obs)

    jsonld_payload = build_fair_jsonld_payload(profile, persistent_uri, "radiation_level", str(dataset_title), date_modified)
    jsonld_payload["sensorId"] = int(sid)
    jsonld_payload["data"] = observations
    return JSONResponse(status_code=int(HTTPStatus.OK), content=jsonld_payload, media_type=media_type, headers={"Vary": "Accept"})

@router.get("/physics/z-bosons/metadata", summary="Descriptor JSON-LD FAIR del flujo Arrow IPC (EOSC D3.3)")
async def get_z_bosons_metadata(request: Request) -> Response:
    """Expone los metadatos legibles por maquina del conjunto resonante Z-Boson."""
    media_type = negotiate_jsonld_media_type(request)
    oracle: PhysicsOracle = request.app.state.oracle
    api_cfg: ApiSettings = request.app.state.api_settings
    try:
        profile = oracle.get_fair_profile("CMS_DIMUON_Z_BOSON_STREAM")
    except RuntimeError as exc:
        raise HTTPException(status_code=int(HTTPStatus.INTERNAL_SERVER_ERROR), detail=str(exc)) from exc

    persistent_uri = resolve_persistent_uri(profile.persistent_id_uri_template, request, api_cfg.public_base_url)
    now_iso = datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    payload = build_fair_jsonld_payload(profile, persistent_uri, "invariant_mass", str(profile.dataset_title_template), now_iso)
    payload["encodingFormat"] = ARROW_IPC_MEDIA_TYPE
    return JSONResponse(status_code=int(HTTPStatus.OK), content=payload, media_type=media_type, headers={"Vary": "Accept"})

@router.get("/physics/z-bosons", summary="Flujo Zero-Copy streaming de resonancias Z-Boson en Apache Arrow IPC")
def get_z_bosons(request: Request, limit: int | None = None) -> StreamingResponse:
    """Transmite RecordBatches Arrow IPC acotados por BD sin materializar la tabla completa en RAM."""
    adbc_transport: AdbcArrowTransport = request.app.state.adbc_transport
    oracle: PhysicsOracle = request.app.state.oracle
    api_cfg: ApiSettings = request.app.state.api_settings
    try:
        profile = oracle.get_fair_profile("CMS_DIMUON_Z_BOSON_STREAM")
    except RuntimeError as exc:
        raise HTTPException(status_code=int(HTTPStatus.INTERNAL_SERVER_ERROR), detail=str(exc)) from exc

    # Tope dinamico desde PostgreSQL 18 (Zero Magic Numbers) y cebado del primer fragmento antes de emitir 200 OK
    chunk_iter = adbc_transport.iter_z_boson_ipc_chunks(limit=limit, max_limit=int(profile.query_row_limit))
    try:
        first_chunk = next(chunk_iter, b"")
    except ValueError as exc:
        chunk_iter.close()
        raise HTTPException(status_code=int(HTTPStatus.UNPROCESSABLE_ENTITY), detail=str(exc)) from exc
    except TimeoutError as exc:
        chunk_iter.close()
        raise HTTPException(
            status_code=int(HTTPStatus.SERVICE_UNAVAILABLE),
            detail=str(exc),
            headers={"Retry-After": "1"},
        ) from exc
    except Exception as exc:
        chunk_iter.close()
        raise HTTPException(
            status_code=int(HTTPStatus.INTERNAL_SERVER_ERROR),
            detail=f"Fallo de transmision columnar ADBC: {str(exc)}",
        ) from exc

    dataset_uri = resolve_persistent_uri(profile.persistent_id_uri_template, request, api_cfg.public_base_url)
    metadata_uri = resolve_persistent_uri("/physics/z-bosons/metadata", request, api_cfg.public_base_url)
    headers = {
        "Link": (
            f'<{dataset_uri}>; rel="cite-as", '
            f'<{metadata_uri}>; rel="describedby"; type="application/ld+json", '
            f'<{profile.license_url}>; rel="license"'
        )
    }
    return StreamingResponse(
        prepend_stream_chunk(first_chunk, chunk_iter),
        media_type=ARROW_IPC_MEDIA_TYPE,
        headers=headers,
    )

@router.post("/knowledge-base/reload", response_model=HealthStatusResponse, dependencies=[Depends(require_api_key)])
async def reload_knowledge_base(request: Request) -> HealthStatusResponse | JSONResponse:
    """Recarga en caliente reglas fisicas en Tier-0 y notifica a Tier-2 via Redis Pub/Sub."""
    db_pool: AsyncConnectionPool = request.app.state.db_pool
    oracle: PhysicsOracle = request.app.state.oracle
    redis_client: redis.Redis = request.app.state.redis_client
    redis_cfg: RedisSettings = request.app.state.redis_settings

    new_snapshot = await load_knowledge_base_async(db_pool)
    oracle.update_snapshot(new_snapshot)
    try:
        subscribers = await redis_client.publish(str(redis_cfg.kb_reload_channel), "reload")
        logger.info(
            "Recarga de Base de Conocimiento difundida en canal=%s suscriptores=%d",
            str(redis_cfg.kb_reload_channel),
            int(subscribers),
        )
    except redis.RedisError as exc:
        logger.warning("No se pudo difundir recarga KB por Redis Pub/Sub: %s", str(exc))
    return await health_check(request)


def create_app(max_body_bytes: int | None = None) -> FastAPI:
    """Fabrica determinista de la aplicacion ASGI Tier-0."""
    effective_limit = int(max_body_bytes) if max_body_bytes is not None else parse_positive_int_env("MAX_BODY_BYTES", 16384)
    application = FastAPI(
        title="EOSC CERN Digital Twin API",
        description="Pasarela Tier-0 con Firewall Cinematico en PostgreSQL 18, Zero-Copy Arrow IPC y FAIR JSON-LD.",
        version="2.1.0",
        lifespan=lifespan,
    )
    application.add_middleware(BodySizeLimitMiddleware, max_bytes=effective_limit)
    application.add_exception_handler(RequestValidationError, validation_error_handler)
    application.include_router(router)
    return application


app = create_app()