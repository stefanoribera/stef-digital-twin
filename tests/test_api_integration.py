import os
from pathlib import Path

import httpx
import pyarrow as pa
import pytest

from stef_twin.api.gateway import create_app, lifespan
from stef_twin.api.middleware import BodySizeLimitMiddleware

# Enrutamiento dinamico sobre stef_net (stef-qa -> stef-api) con respaldo local
API_BASE_URL = os.getenv("API_BASE_URL", "http://stef-api:8000")

def test_telemetry_valid_json_ld() -> None:
    """Verifica cumplimiento FAIR JSON-LD (EOSC D3.3: FsF-F1, FsF-F2, FsF-R1.1, FsF-R1.2)."""
    response = httpx.get(f"{API_BASE_URL}/telemetry/50", timeout=10.0)
    assert response.status_code in [200, 404], f"Estado HTTP inesperado: {response.status_code}"

    if response.status_code == 200:
        data = response.json()
        assert data.get("@context") == "https://schema.org"
        assert data.get("@type") == "Dataset"
        assert str(data.get("identifier", "")).startswith("https://w3id.org/stef-digital-twin/")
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
            assert r_meta.json()["encodingFormat"] == "application/vnd.apache.arrow.stream"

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

def test_oracle_valid_resonance_ingestion():
    """
    Golden Path Integration Test.
    Asserts the pipeline correctly queues a mathematically valid Z-Boson collision event.
    """
    valid_payload = {
        "pt1": 45.6, "eta1": 0.0, "phi1": 0.0, 
        "pt2": 45.6, "eta2": 0.0, "phi2": 3.14159
    }
    
    response = httpx.post(
        f"{API_BASE_URL}/collision", 
        json=valid_payload, 
        headers=AUTH_HEADERS
    )
    
    assert response.status_code == 202, f"Pipeline blocked valid physics payload: {response.text}"
    data = response.json()
    assert data.get("status") == "queued", "Payload not enqueued to Redis broker."
    assert isinstance(data.get("queue_depth"), int), "Invalid broker queue depth returned."