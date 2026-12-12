import os
from collections.abc import AsyncIterator
from dataclasses import replace
from pathlib import Path

import httpx
import psycopg
import pyarrow as pa
import pytest
import redis
import redis.asyncio as aioredis

import stef_twin.api.gateway as gateway_mod
from stef_twin.api.gateway import create_app, lifespan, probe_postgres_ready, probe_redis_ready
from stef_twin.api.middleware import BodySizeLimitMiddleware
from stef_twin.engine.config import load_db_settings, load_redis_settings

# Enrutamiento dinamico sobre stef_net (stef-qa -> stef-api) con respaldo local
API_BASE_URL = os.getenv("API_BASE_URL", "http://stef-api:8000")

def test_telemetry_valid_json_ld() -> None:
    """Verifica cumplimiento FAIR JSON-LD (EOSC D3.3: FsF-F1, FsF-F2, FsF-I1, FsF-R1.1, FsF-R1.2)."""
    response = httpx.get(f"{API_BASE_URL}/telemetry/50", timeout=10.0)
    assert response.status_code in [200, 404], f"Estado HTTP inesperado: {response.status_code}"

    if response.status_code == 200:
        assert response.headers.get("content-type", "").startswith("application/ld+json")
        assert response.headers.get("vary") == "Accept"
        data = response.json()
        assert data.get("@context") == "https://schema.org"
        assert data.get("@type") == "Dataset"
        identifier = str(data.get("identifier", ""))
        assert identifier.startswith(("http://", "https://")) and identifier.endswith("/telemetry/50")
        assert "w3id.org" not in identifier
        assert data.get("datePublished") == "2026-11-18"
        assert bool(data.get("dateModified"))
        assert data.get("variableMeasured", {}).get("unitUri") == "http://qudt.org/vocab/unit/MilliSV-PER-HR"
        assert "isBasedOn" not in data
        assert str(data.get("license", "")).startswith("https://creativecommons.org/")
        assert "creator" in data and "publisher" in data
        assert isinstance(data.get("data"), list) and len(data["data"]) > 0

def test_telemetry_out_of_bounds_rejection():
    """
    EOSC D3.1 Input Validation Test.
    Asserts the API actively rejects sensor IDs outside the physical detector array limits.
    """
    # Sensor ID 999 violates the Pydantic Path(le=100) constraint
    response = httpx.get(f"{API_BASE_URL}/telemetry/999")
    
    # Assert the Domain Logic Firewall halts the request before database execution
    assert response.status_code == 422, "API failed to reject out-of-bounds sensor ID"
    
    # Verify the ASGI exception handler intercepts and formats the error correctly
    errors = response.json().get("detail")
    assert isinstance(errors, list), "Error format does not match OpenAPI/FastAPI standards"
    assert errors[0]["type"] == "less_than_equal", "Incorrect validation error type raised"

def _extract_api_key() -> str:
    """Resuelve INGEST_API_KEY desde variables de entorno o respaldo local .env."""
    env_val = os.getenv("INGEST_API_KEY", "").strip()
    if env_val:
        return env_val
    env_path = Path(".env")
    if env_path.is_file():
        for line in env_path.read_text(encoding="utf-8").splitlines():
            if line.startswith("INGEST_API_KEY="):
                return line.split("=", 1)[1].strip().strip("\"'")
    raise RuntimeError("Fallo critico de seguridad: INGEST_API_KEY ausente en entorno y .env.")

AUTH_HEADERS = {
    "X-API-Key": _extract_api_key(),
    "Content-Type": "application/json"
}

async def test_inprocess_asgi_gateway_fair_and_oracle() -> None:
    """Ejercita en proceso todas las rutas FAIR, Arrow IPC y recarga O(1) para cobertura D3.1."""
    local_app = create_app()
    async with lifespan(local_app):
        transport = httpx.ASGITransport(app=local_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            r_health = await client.get("/health")
            assert r_health.status_code == 200
            assert r_health.json()["guardrails_loaded"] >= 5

            r_tel = await client.get("/telemetry/50")
            assert r_tel.status_code in [200, 404]

            r_low = await client.get("/telemetry/0")
            assert r_low.status_code == 422
            assert r_low.json()["detail"][0]["type"] == "greater_than_equal"

            r_high = await client.get("/telemetry/999")
            assert r_high.status_code == 422
            assert r_high.json()["detail"][0]["type"] == "less_than_equal"

            r_meta = await client.get("/physics/z-bosons/metadata")
            assert r_meta.status_code == 200
            assert r_meta.headers.get("content-type", "").startswith("application/ld+json")
            meta_json = r_meta.json()
            assert meta_json["encodingFormat"] == "application/vnd.apache.arrow.stream"
            assert meta_json["datePublished"] == "2026-11-18"
            assert bool(meta_json["dateModified"])
            assert meta_json["variableMeasured"]["unitUri"] == "http://qudt.org/vocab/unit/GigaEV"
            assert meta_json["isBasedOn"] == "https://doi.org/10.7483/OPENDATA.CMS.XBN9.HFGT"

            r_tel_meta = await client.get("/telemetry/metadata")
            assert r_tel_meta.status_code == 200
            assert r_tel_meta.headers.get("content-type", "").startswith("application/ld+json")
            assert r_tel_meta.json()["identifier"].endswith("/telemetry/metadata")
            assert r_tel_meta.json()["variableMeasured"]["unitUri"] == "http://qudt.org/vocab/unit/MilliSV-PER-HR"

            r_arrow = await client.get("/physics/z-bosons?limit=5")
            assert r_arrow.status_code == 200
            assert "describedby" in r_arrow.headers.get("link", "")
            table = pa.ipc.open_stream(r_arrow.content).read_all()
            assert table.schema.names == ["invariant_mass"]

            r_bad_limit = await client.get("/physics/z-bosons?limit=0")
            assert r_bad_limit.status_code == 422

            r_eta = await client.post(
                "/collision",
                json={"pt1": 45.0, "pt2": 45.0, "eta1": 2.9, "eta2": 0.0, "phi1": 0.0, "phi2": 1.0},
                headers={**AUTH_HEADERS, "Accept-Language": "en-US,en;q=0.9"},
            )
            assert r_eta.status_code == 422
            assert "Geometric Violation" in r_eta.json()["detail"]

            r_reload = await client.post("/knowledge-base/reload", headers=AUTH_HEADERS)
            assert r_reload.status_code == 200

def test_oracle_kinematic_rejection():
    """
    Adversarial Integration Test.
    Asserts the PhysicsOracle rejects payloads exceeding the 6800 GeV theoretical limit.
    """
    poisoned_payload = {
        "pt1": 7000.0, "eta1": 1.2, "phi1": 0.5,
        "pt2": 42.0, "eta2": -0.8, "phi2": -2.1
    }
    
    response = httpx.post(
        f"{API_BASE_URL}/collision", 
        json=poisoned_payload, 
        headers=AUTH_HEADERS
    )
    
    assert response.status_code == 422, "Security Failure: Oracle permitted kinematically impossible payload."
    error_detail = response.json().get("detail", "")
    assert "Kinematic Violation" in error_detail, "Oracle rejected payload for the wrong reason."

async def test_inprocess_asgi_security_and_body_limits() -> None:
    """Verifica autenticacion constant-time (401), limite ASGI (413) y sanitizacion NaN (422)."""
    with pytest.raises(ValueError):
        BodySizeLimitMiddleware(create_app(), max_bytes=0)

    bounded_app = create_app(max_body_bytes=128)
    async with lifespan(bounded_app):
        transport = httpx.ASGITransport(app=bounded_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            r_no_key = await client.post(
                "/collision",
                json={"pt1": 45.0, "pt2": 45.0, "eta1": 0.0, "eta2": 0.0, "phi1": 0.0, "phi2": 3.14},
            )
            assert r_no_key.status_code == 401

            r_oversized = await client.post("/collision", content=b"x" * 256, headers=AUTH_HEADERS)
            assert r_oversized.status_code == 413

            nan_raw = b'{"pt1": NaN, "pt2": 45.0, "eta1": 0.0, "eta2": 0.0, "phi1": 0.0, "phi2": 1.0}'
            r_nan = await client.post("/collision", content=nan_raw, headers=AUTH_HEADERS)
            assert r_nan.status_code == 422

def test_oracle_valid_resonance_ingestion() -> None:
    """
    Golden Path Integration Test.
    Asserts the pipeline correctly queues a mathematically valid Z-Boson collision event and cleans up synthetic state.
    """
    marker_pt1 = 45.6001234
    valid_payload = {
        "pt1": marker_pt1, "eta1": 0.0, "phi1": 0.0,
        "pt2": 45.6, "eta2": 0.0, "phi2": 3.14159,
    }
    db_cfg = load_db_settings()
    redis_cfg = load_redis_settings()
    redis_sync = redis.Redis(host=redis_cfg.host, port=int(redis_cfg.port), password=redis_cfg.password, decode_responses=True)
    try:
        response = httpx.post(
            f"{API_BASE_URL}/collision",
            json=valid_payload,
            headers=AUTH_HEADERS,
        )
        assert response.status_code == 202, f"Pipeline blocked valid physics payload: {response.text}"
        data = response.json()
        assert data.get("status") == "queued", "Payload not enqueued to Redis broker."
        assert isinstance(data.get("queue_depth"), int), "Invalid broker queue depth returned."
    finally:
        recent_entries = redis_sync.xrevrange(redis_cfg.stream_name, count=10)
        ids_to_del = [
            eid for eid, fields in recent_entries
            if isinstance(fields, dict) and "45.6001234" in str(fields.get("payload", ""))
        ]
        if ids_to_del:
            redis_sync.xdel(redis_cfg.stream_name, *ids_to_del)
        redis_sync.close()
        with psycopg.connect(db_cfg.uri) as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM public.physics_events WHERE pt1 = %s", (float(marker_pt1),))
            conn.commit()


async def test_fair_d3_3_content_negotiation_and_public_base_url(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verifica negociacion HTTP Accept (D3.3 Tabla 2) y resolucion de PID con PUBLIC_BASE_URL."""
    monkeypatch.setenv("PUBLIC_BASE_URL", "https://twin.ifca.es")
    fair_app = create_app()
    async with lifespan(fair_app):
        transport = httpx.ASGITransport(app=fair_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            r_ld = await client.get("/physics/z-bosons/metadata", headers={"Accept": "application/ld+json"})
            assert r_ld.status_code == 200
            assert r_ld.headers.get("content-type", "").startswith("application/ld+json")
            assert r_ld.json()["@id"] == "https://twin.ifca.es/physics/z-bosons"
            assert r_ld.json()["identifier"] == "https://twin.ifca.es/physics/z-bosons"

            r_json = await client.get("/telemetry/metadata", headers={"Accept": "application/json"})
            assert r_json.status_code == 200
            assert r_json.headers.get("content-type", "").startswith("application/json")
            assert r_json.json()["@id"] == "https://twin.ifca.es/telemetry/metadata"

            r_weighted = await client.get("/telemetry/50", headers={"Accept": "application/json, application/ld+json;q=0.5"})
            assert r_weighted.status_code in [200, 404]
            if r_weighted.status_code == 200:
                assert r_weighted.headers.get("content-type", "").startswith("application/json")
                assert r_weighted.json()["@id"] == "https://twin.ifca.es/telemetry/50"

            r_wildcard = await client.get("/physics/z-bosons/metadata", headers={"Accept": "text/html, */*;q=0.8"})
            assert r_wildcard.status_code == 200
            assert r_wildcard.headers.get("content-type", "").startswith("application/ld+json")

            r_bad_q = await client.get("/physics/z-bosons/metadata", headers={"Accept": "application/json;q=bad, application/ld+json"})
            assert r_bad_q.status_code == 200
            assert r_bad_q.headers.get("content-type", "").startswith("application/ld+json")

            r_406 = await client.get("/physics/z-bosons/metadata", headers={"Accept": "text/csv"})
            assert r_406.status_code == 406

            r_arrow = await client.get("/physics/z-bosons?limit=2")
            assert r_arrow.status_code == 200
            assert "https://twin.ifca.es/physics/z-bosons" in r_arrow.headers.get("link", "")
            assert "https://twin.ifca.es/physics/z-bosons/metadata" in r_arrow.headers.get("link", "")


class _NonHttpTracker:
    """Rastreador plano de llamadas ASGI para scopes distintos de http."""

    def __init__(self) -> None:
        self.called = False

    async def app(self, scope: object, receive: object, send: object) -> None:
        self.called = True


async def _noop_receive() -> dict[str, object]:
    """Receptor ASGI vacio de nivel superior."""
    return {"type": "lifespan.startup"}


async def _noop_send(message: object) -> None:
    """Emisor ASGI vacio de nivel superior."""
    return None


async def _chunked_oversized_stream() -> AsyncIterator[bytes]:
    """Generador asincrono chunked sin Content-Length que excede 128 bytes."""
    yield b'{"pt1": 45.0, "pt2": 45.0, '
    yield b'"eta1": 0.0, "eta2": 0.0, ' + (b"0" * 160) + b"}"


class _BrokenDbPool:
    """Pool PostgreSQL simulado que falla al abrir conexion."""

    def connection(self) -> object:
        raise RuntimeError("DB unreachable")


class _BrokenRedisClient:
    """Cliente Redis simulado que falla en PING."""

    async def ping(self) -> bool:
        raise aioredis.ConnectionError("Redis unreachable")


async def _probe_always_false(target: object, timeout_sec: float) -> bool:
    """Sondeo de salud simulado que devuelve False."""
    return False


async def _raise_redis_eval_error(*args: object, **kwargs: object) -> int:
    """Simula fallo de ejecucion Lua sobre Redis."""
    raise aioredis.RedisError("pool exhausted")


async def test_inprocess_asgi_chunked_body_and_non_http_scope() -> None:
    """Cubre flujo chunked en _LimitedReceiveProxy (HTTP 413) y bypass de scopes no HTTP."""
    tracker = _NonHttpTracker()
    middleware = BodySizeLimitMiddleware(tracker.app, max_bytes=128)
    await middleware({"type": "lifespan"}, _noop_receive, _noop_send)
    assert tracker.called is True

    bounded_app = create_app(max_body_bytes=128)
    async with lifespan(bounded_app):
        transport = httpx.ASGITransport(app=bounded_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            r_chunked = await client.post("/collision", content=_chunked_oversized_stream(), headers=AUTH_HEADERS)
            assert r_chunked.status_code == 413


async def test_inprocess_collision_lua_happy_path_and_saturation(monkeypatch: pytest.MonkeyPatch) -> None:
    """Cubre ruta feliz 202 y contrapresion Lua/RedisError 503 en POST /collision sobre stream aislado."""
    local_app = create_app()
    isolated_stream = "cms_collisions_stream_pytest_api_gateway"
    valid_json = {"pt1": 45.6, "pt2": 45.6, "eta1": 0.0, "eta2": 0.0, "phi1": 0.0, "phi2": 3.14159}
    async with lifespan(local_app):
        local_app.state.redis_settings = replace(
            local_app.state.redis_settings,
            stream_name=isolated_stream,
            max_queue_depth=1,
        )
        await local_app.state.redis_client.delete(isolated_stream)
        try:
            transport = httpx.ASGITransport(app=local_app)
            async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                r_ok = await client.post("/collision", json=valid_json, headers=AUTH_HEADERS)
                assert r_ok.status_code == 202
                assert r_ok.json() == {"status": "queued", "queue_depth": 1}

                r_sat = await client.post("/collision", json=valid_json, headers=AUTH_HEADERS)
                assert r_sat.status_code == 503
                assert r_sat.headers.get("retry-after") == "1"

                monkeypatch.setattr(local_app.state.redis_client, "eval", _raise_redis_eval_error)
                r_err = await client.post("/collision", json=valid_json, headers=AUTH_HEADERS)
                assert r_err.status_code == 503
                assert r_err.headers.get("retry-after") == "1"
        finally:
            await local_app.state.redis_client.delete(isolated_stream)


async def test_inprocess_health_probes_and_degraded_ready(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verifica /health/live, /health/ready sano y degradacion 503 ante fallo de estado."""
    assert await probe_postgres_ready(_BrokenDbPool(), 0.2) is False
    assert await probe_redis_ready(_BrokenRedisClient(), 0.2) is False

    local_app = create_app()
    async with lifespan(local_app):
        transport = httpx.ASGITransport(app=local_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            r_live = await client.get("/health/live")
            assert r_live.status_code == 200
            assert r_live.json() == {"status": "alive"}

            r_ready = await client.get("/health/ready")
            assert r_ready.status_code == 200
            assert r_ready.json()["postgres_ready"] is True
            assert r_ready.json()["redis_ready"] is True

            monkeypatch.setattr(gateway_mod, "probe_postgres_ready", _probe_always_false)
            r_degraded = await client.get("/health/ready")
            assert r_degraded.status_code == 503
            assert r_degraded.json()["status"] == "degraded"
            assert r_degraded.json()["postgres_ready"] is False


async def test_openapi_contract_svcqc_api() -> None:
    """Valida contrato OpenAPI 3.x, rutas, esquema X-API-Key y modelos (EOSC D3.1 SvcQC.Api)."""
    local_app = create_app()
    local_app.state.skip_lifespan_io = True
    async with lifespan(local_app):
        transport = httpx.ASGITransport(app=local_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            r_spec = await client.get("/openapi.json")
            assert r_spec.status_code == 200
            spec = r_spec.json()

    assert str(spec.get("openapi", "")).startswith("3.")
    expected_paths = {
        "/health/live",
        "/health",
        "/health/ready",
        "/collision",
        "/telemetry/metadata",
        "/telemetry/{sensor_id}",
        "/physics/z-bosons/metadata",
        "/physics/z-bosons",
        "/knowledge-base/reload",
    }
    assert expected_paths.issubset(set(spec.get("paths", {}).keys()))

    sec_schemes = spec.get("components", {}).get("securitySchemes", {})
    assert sec_schemes.get("APIKeyHeader") == {"type": "apiKey", "in": "header", "name": "X-API-Key"}
    assert {"APIKeyHeader": []} in spec["paths"]["/collision"]["post"].get("security", [])
    assert {"APIKeyHeader": []} in spec["paths"]["/knowledge-base/reload"]["post"].get("security", [])

    schemas = spec.get("components", {}).get("schemas", {})
    for schema_name in ("CollisionPayload", "CollisionQueuedResponse", "HealthStatusResponse", "LivenessStatusResponse", "HTTPValidationError"):
        assert schema_name in schemas