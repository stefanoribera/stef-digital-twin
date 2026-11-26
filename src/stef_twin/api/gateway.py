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

import logging
import secrets
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from http import HTTPStatus
from typing import Annotated, Any

import redis.asyncio as redis
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Request, Response, Security
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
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
from stef_twin.engine.knowledge_base import load_knowledge_base_async
from stef_twin.engine.physics_oracle import PhysicsOracle
from stef_twin.engine.schemas import CollisionPayload, CollisionQueuedResponse, HealthStatusResponse

logger = logging.getLogger(__name__)

# Script Lua atomico: evita condiciones de carrera entre LLEN y RPUSH bajo rafagas
# concurrentes y garantiza semantica de cola FIFO (RPUSH cola + BLPOP cabeza).
_PUSH_IF_SPACE_LUA = """
if redis.call('LLEN', KEYS[1]) >= tonumber(ARGV[2]) then
  return 0
end
return redis.call('RPUSH', KEYS[1], ARGV[1])
"""

_API_KEY_HEADER = APIKeyHeader(name="X-API-Key", auto_error=False)
router = APIRouter()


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

    await db_pool.open()
    try:
        snapshot = await load_knowledge_base_async(db_pool)
        app.state.db_pool = db_pool
        app.state.redis_client = redis_client
        app.state.redis_settings = redis_cfg
        app.state.api_settings = api_cfg
        app.state.oracle = PhysicsOracle(snapshot, default_language_iso=api_cfg.default_language_iso)
        app.state.adbc_transport = AdbcArrowTransport(db_cfg.uri)
        logger.info("Pasarela Tier-0 operativa con Base de Conocimiento en O(1) RAM.")
        yield
    finally:
        logger.info("Cerrando pools asincronos de PostgreSQL 18 y Redis...")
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


@router.get("/health", response_model=HealthStatusResponse, summary="Estado operativo Tier-0 (EOSC SvcQC.Mon)")
async def health_check(request: Request) -> HealthStatusResponse:
    """Expone metricas de hidratacion en RAM de la Base de Conocimiento."""
    oracle: PhysicsOracle = request.app.state.oracle
    snap = oracle.snapshot
    i18n_count = sum(len(templates) for templates in snap.i18n_templates.values())
    return HealthStatusResponse(
        status="operational",
        guardrails_loaded=int(len(snap.guardrails)),
        resonances_loaded=int(len(snap.resonances)),
        i18n_templates_loaded=int(i18n_count),
        fair_profiles_loaded=int(len(snap.fair_profiles)),
    )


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
            str(redis_cfg.queue_name),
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


@router.get("/telemetry/{sensor_id}", summary="Telemetria reciente con metadatos FAIR JSON-LD (EOSC D3.3)")
async def get_telemetry(sensor_id: int, request: Request) -> Response:
    """Recupera lecturas mediante Index-Only Scan y las envuelve en JSON-LD FAIRsFAIR."""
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

    persistent_uri = profile.persistent_id_uri_template.format(sensor_id=int(sid))
    dataset_title = profile.dataset_title_template.format(sensor_id=int(sid))
    observations = [
        {
            "@type": "Observation",
            "observationDate": str(row[0].isoformat() if hasattr(row[0], "isoformat") else row[0]),
            "value": float(row[1]),
            "unitText": str(profile.measurement_unit_text),
            "unitCode": str(profile.measurement_unit_code),
        }
        for row in records
    ]

    jsonld_payload = {
        "@context": str(profile.jsonld_context_url),
        "@type": str(profile.jsonld_dataset_type),
        "@id": str(persistent_uri),
        "identifier": str(persistent_uri),
        "sensorId": int(sid),
        "name": str(dataset_title),
        "description": str(profile.dataset_description),
        "license": str(profile.license_url),
        "isAccessibleForFree": True,
        "creator": {"@type": "Organization", "name": str(profile.creator_name)},
        "publisher": {"@type": "Organization", "name": str(profile.publisher_name)},
        "keywords": list(profile.keywords),
        "measurementTechnique": str(profile.provenance_statement),
        "variableMeasured": {
            "@type": "PropertyValue",
            "name": "radiation_level",
            "unitText": str(profile.measurement_unit_text),
            "unitCode": str(profile.measurement_unit_code),
        },
        "data": observations,
    }
    return JSONResponse(status_code=int(HTTPStatus.OK), content=jsonld_payload)


@router.get("/physics/z-bosons/metadata", summary="Descriptor JSON-LD FAIR del flujo Arrow IPC (EOSC D3.3)")
async def get_z_bosons_metadata(request: Request) -> dict[str, Any]:
    """Expone los metadatos legibles por maquina del conjunto resonante Z-Boson."""
    oracle: PhysicsOracle = request.app.state.oracle
    profile = oracle.snapshot.fair_profiles.get("CMS_DIMUON_Z_BOSON_STREAM")
    if profile is None:
        raise HTTPException(status_code=int(HTTPStatus.INTERNAL_SERVER_ERROR), detail="Perfil FAIR Z-Boson ausente.")

    return {
        "@context": str(profile.jsonld_context_url),
        "@type": str(profile.jsonld_dataset_type),
        "@id": str(profile.persistent_id_uri_template),
        "identifier": str(profile.persistent_id_uri_template),
        "name": str(profile.dataset_title_template),
        "description": str(profile.dataset_description),
        "license": str(profile.license_url),
        "isAccessibleForFree": True,
        "encodingFormat": ARROW_IPC_MEDIA_TYPE,
        "creator": {"@type": "Organization", "name": str(profile.creator_name)},
        "publisher": {"@type": "Organization", "name": str(profile.publisher_name)},
        "keywords": list(profile.keywords),
        "measurementTechnique": str(profile.provenance_statement),
        "variableMeasured": {
            "@type": "PropertyValue",
            "name": "invariant_mass",
            "unitText": str(profile.measurement_unit_text),
            "unitCode": str(profile.measurement_unit_code),
        },
    }


@router.get("/physics/z-bosons", summary="Flujo Zero-Copy de resonancias Z-Boson en Apache Arrow IPC")
def get_z_bosons(request: Request, limit: int | None = None) -> Response:
    """Transmite memoria Arrow IPC via ADBC en threadpool sin bloquear el bucle ASGI."""
    adbc_transport: AdbcArrowTransport = request.app.state.adbc_transport
    oracle: PhysicsOracle = request.app.state.oracle
    profile = oracle.snapshot.fair_profiles.get("CMS_DIMUON_Z_BOSON_STREAM")

    try:
        ipc_bytes = adbc_transport.stream_z_boson_ipc_bytes(limit=limit)
    except ValueError as exc:
        raise HTTPException(status_code=int(HTTPStatus.UNPROCESSABLE_ENTITY), detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(
            status_code=int(HTTPStatus.INTERNAL_SERVER_ERROR),
            detail=f"Fallo de transmision columnar ADBC: {str(exc)}",
        ) from exc

    headers: dict[str, str] = {}
    if profile is not None:
        headers["Link"] = (
            f'<{profile.persistent_id_uri_template}>; rel="cite-as", '
            f'</physics/z-bosons/metadata>; rel="describedby"; type="application/ld+json", '
            f'<{profile.license_url}>; rel="license"'
        )
    return Response(content=ipc_bytes, media_type=ARROW_IPC_MEDIA_TYPE, headers=headers)


@router.post("/knowledge-base/reload", response_model=HealthStatusResponse, dependencies=[Depends(require_api_key)])
async def reload_knowledge_base(request: Request) -> HealthStatusResponse:
    """Recarga en caliente reglas fisicas y plantillas T100 desde PostgreSQL 18."""
    db_pool: AsyncConnectionPool = request.app.state.db_pool
    oracle: PhysicsOracle = request.app.state.oracle
    new_snapshot = await load_knowledge_base_async(db_pool)
    oracle.update_snapshot(new_snapshot)
    return await health_check(request)


def create_app(max_body_bytes: int | None = None) -> FastAPI:
    """Fabrica determinista de la aplicacion ASGI Tier-0."""
    effective_limit = int(max_body_bytes) if max_body_bytes is not None else parse_positive_int_env("MAX_BODY_BYTES", 16384)
    application = FastAPI(
        title="EOSC CERN Digital Twin API",
        description="Pasarela Tier-0 con Firewall Cinematico en PostgreSQL 18, Zero-Copy Arrow IPC y FAIR JSON-LD.",
        version="2.0.0",
        lifespan=lifespan,
    )
    application.add_middleware(BodySizeLimitMiddleware, max_bytes=effective_limit)
    application.add_exception_handler(RequestValidationError, validation_error_handler)
    application.include_router(router)
    return application


app = create_app()