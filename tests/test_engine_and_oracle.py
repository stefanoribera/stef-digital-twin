"""Pruebas unitarias e integradas para el nucleo stef_twin.engine (EOSC D3.1 [QC.Uni]).

Cobertura Estructural y Fisica:
    1. config.py: fallo rapido (Fail-Fast) ante credenciales ausentes, rechazo
       de enteros/flotantes no positivos y escapado RFC 3986 de URIs PostgreSQL.
    2. schemas.py: bloqueo estricto de NaN/Infinity y campos extra no declarados.
    3. knowledge_base.py: hidratacion asincrona real contra PostgreSQL 18,
       interpolacion T100 bilingue (es/en) y modo Fail-Closed ante instantaneas vacias.
    4. physics_oracle.py: cotas abiertas/cerradas de pT, aceptancia |eta| <= 2.4,
       ciclo azimutal [-pi, pi], ventana del Boson Z0 y recarga en caliente O(1).
    5. adbc_transport.py: serializacion en memoria y lectura real Arrow IPC.
"""

import math

import pyarrow as pa
import pytest
from psycopg_pool import AsyncConnectionPool
from pydantic import ValidationError

from stef_twin.engine.adbc_transport import AdbcArrowTransport, serialize_arrow_table_to_ipc
from stef_twin.engine.config import (
    build_postgres_uri,
    configure_logging,
    load_api_settings,
    load_db_settings,
    load_redis_settings,
    load_ui_settings,
    load_worker_settings,
    parse_positive_float_env,
    parse_positive_int_env,
    require_env,
)
from stef_twin.engine.knowledge_base import (
    FairDatasetProfile,
    KinematicGuardrail,
    KnowledgeBaseSnapshot,
    ParticleResonance,
    load_knowledge_base_async,
)
from stef_twin.engine.physics_oracle import PhysicsOracle
from stef_twin.engine.schemas import CollisionPayload, TelemetryPayload


def build_synthetic_snapshot() -> KnowledgeBaseSnapshot:
    """Construye una instantanea determinista en RAM para pruebas hermeticas."""
    guardrails = {
        "RAW_SENSOR_PT_CEILING_GEV": KinematicGuardrail(
            guardrail_id=4,
            guardrail_code="RAW_SENSOR_PT_CEILING_GEV",
            min_value=0.0,
            max_value=10000.0,
            is_min_inclusive=False,
            is_max_inclusive=True,
            unit_of_measure="GeV/c",
            violation_code="ERR_KINEMATIC_PT_NON_POSITIVE",
        ),
        "RAW_SENSOR_ETA_BOUNDS": KinematicGuardrail(
            guardrail_id=5,
            guardrail_code="RAW_SENSOR_ETA_BOUNDS",
            min_value=-5.0,
            max_value=5.0,
            is_min_inclusive=True,
            is_max_inclusive=True,
            unit_of_measure="adimensional",
            violation_code="ERR_GEOMETRIC_ETA_EXCEEDED",
        ),
        "LHC_MAX_SINGLE_PARTICLE_PT_GEV": KinematicGuardrail(
            guardrail_id=1,
            guardrail_code="LHC_MAX_SINGLE_PARTICLE_PT_GEV",
            min_value=0.0,
            max_value=6800.0,
            is_min_inclusive=False,
            is_max_inclusive=True,
            unit_of_measure="GeV/c",
            violation_code="ERR_KINEMATIC_PT_EXCEEDED",
        ),
        "CMS_MUON_ACCEPTANCE_ETA": KinematicGuardrail(
            guardrail_id=2,
            guardrail_code="CMS_MUON_ACCEPTANCE_ETA",
            min_value=-2.4,
            max_value=2.4,
            is_min_inclusive=True,
            is_max_inclusive=True,
            unit_of_measure="adimensional",
            violation_code="ERR_GEOMETRIC_ETA_EXCEEDED",
        ),
        "AZIMUTHAL_ANGLE_PHI_RAD": KinematicGuardrail(
            guardrail_id=3,
            guardrail_code="AZIMUTHAL_ANGLE_PHI_RAD",
            min_value=-math.pi,
            max_value=math.pi,
            is_min_inclusive=True,
            is_max_inclusive=True,
            unit_of_measure="rad",
            violation_code="ERR_AZIMUTHAL_PHI_OUT_OF_BOUNDS",
        ),
    }
    resonances = {
        "Z_BOSON": ParticleResonance(
            resonance_id=1,
            particle_code="Z_BOSON",
            particle_name="Boson Z0",
            rest_mass_gev=91.1876,
            mass_tolerance_gev=5.0,
            classification_label="Z_BOSON_CANDIDATE",
            match_code="OPT_Z_BOSON_RESONANCE",
            background_code="INFO_STANDARD_MODEL_BACKGROUND",
        )
    }
    fair_profiles = {
        "SYNCHROTRON_RADIATION_TELEMETRY": FairDatasetProfile(
            dataset_profile_code="SYNCHROTRON_RADIATION_TELEMETRY",
            jsonld_context_url="https://schema.org",
            jsonld_dataset_type="Dataset",
            persistent_id_uri_template="https://w3id.org/stef-digital-twin/telemetry/sensor/{sensor_id}",
            dataset_title_template="Sensor {sensor_id}",
            dataset_description="Serie temporal sincrotron.",
            license_url="https://creativecommons.org/licenses/by/4.0/",
            creator_name="Operation Digital Twin",
            publisher_name="IFCA",
            keywords=("EOSC", "FAIR"),
            provenance_statement="PostgreSQL 18",
            measurement_unit_text="mSv/h",
            measurement_unit_code="MSV_PER_HR",
            sensor_id_min=1,
            sensor_id_max=100,
            radiation_min_msvh=0.0,
            radiation_max_msvh=1000000.0,
            query_row_limit=10,
        )
    }
    default_templates = {
        "ERR_KINEMATIC_PT_EXCEEDED": "Kinematic Violation: pT={actual:.2f} > {max_val:.1f}",
        "ERR_KINEMATIC_PT_NON_POSITIVE": "Kinematic Violation: pT={actual:.4f} outside ADC ({min_val:.1f}, {max_val:.1f}]",
        "ERR_GEOMETRIC_ETA_EXCEEDED": "Geometric Violation: |eta|={actual:.2f} > {max_val:.1f}",
        "ERR_AZIMUTHAL_PHI_OUT_OF_BOUNDS": "Geometric Violation: phi={actual:.4f}",
        "OPT_KINEMATICS_PASS": "OK",
        "OPT_Z_BOSON_RESONANCE": "Z0 at {invariant_mass:.2f} GeV",
        "INFO_STANDARD_MODEL_BACKGROUND": "Background at {invariant_mass:.2f} GeV",
        "BROKEN_TEMPLATE": "Valor faltante {missing_key}",
    }
    i18n_templates = {
        "es": {
            "ERR_KINEMATIC_PT_EXCEEDED": "Violacion [Kinematic Violation]: {actual:.2f} > {max_val:.1f}",
            "OPT_KINEMATICS_PASS": "Cinematica validada.",
        }
    }
    return KnowledgeBaseSnapshot(
        guardrails=guardrails,
        resonances=resonances,
        i18n_templates=i18n_templates,
        default_templates=default_templates,
        fair_profiles=fair_profiles,
    )


def test_config_loaders_and_rfc3986_escaping(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verifica carga determinista de entorno, escapado URI y guardas Fail-Fast."""
    configure_logging("INFO")
    uri = build_postgres_uri("stef-db", 5432, "admin@org", "p@ss:w/rd?#%", "synch db")
    assert "admin%40org:p%40ss%3Aw%2Frd%3F%23%25@stef-db:5432/synch%20db" in uri

    monkeypatch.delenv("MISSING_SECRET_VAR", raising=False)
    with pytest.raises(RuntimeError):
        require_env("MISSING_SECRET_VAR")

    monkeypatch.setenv("BAD_INT_VAR", "0")
    with pytest.raises(ValueError):
        parse_positive_int_env("BAD_INT_VAR", 10)

    monkeypatch.setenv("BAD_FLOAT_VAR", "-1.5")
    with pytest.raises(ValueError):
        parse_positive_float_env("BAD_FLOAT_VAR", 1.0)

    monkeypatch.setenv("PUBLIC_BASE_URL", "https://twin.ifca.es/")
    api_cfg_pub = load_api_settings()
    assert api_cfg_pub.public_base_url == "https://twin.ifca.es"

    monkeypatch.setenv("PUBLIC_BASE_URL", "ftp://invalid.host")
    with pytest.raises(ValueError):
        load_api_settings()

    monkeypatch.delenv("PUBLIC_BASE_URL", raising=False)
    db_cfg = load_db_settings()
    redis_cfg = load_redis_settings()
    api_cfg = load_api_settings()
    worker_cfg = load_worker_settings()
    ui_cfg = load_ui_settings()
    assert db_cfg.port > 0
    assert redis_cfg.max_queue_depth > 0
    assert len(api_cfg.ingest_api_key) > 0
    assert api_cfg.public_base_url == ""
    assert worker_cfg.batch_size > 0
    assert ui_cfg.api_url.startswith("http")


def test_schemas_block_nan_infinity_and_extra_fields() -> None:
    """Verifica que Pydantic v2 rechace NaN, Infinity y claves desconocidas."""
    tel = TelemetryPayload(sensor_id=10, radiation_level=12.5)
    assert tel.sensor_id == 10

    with pytest.raises(ValidationError):
        CollisionPayload(pt1=float("nan"), pt2=40.0, eta1=0.0, eta2=0.0, phi1=0.0, phi2=1.0)

    with pytest.raises(ValidationError):
        CollisionPayload(pt1=40.0, pt2=float("inf"), eta1=0.0, eta2=0.0, phi1=0.0, phi2=1.0)

    with pytest.raises(ValidationError):
        CollisionPayload.model_validate(
            {"pt1": 40.0, "pt2": 40.0, "eta1": 0.0, "eta2": 0.0, "phi1": 0.0, "phi2": 1.0, "rogue": 1}
        )


def test_snapshot_message_resolution_fallbacks() -> None:
    """Cubre resolucion localizada, respaldo por defecto y plantillas faltantes."""
    snap = build_synthetic_snapshot()
    assert snap.is_ready() is True
    assert "Cinematica" in snap.resolve_message("OPT_KINEMATICS_PASS", language_iso="es")
    assert snap.resolve_message("OPT_KINEMATICS_PASS", language_iso="fr") == "OK"
    assert "[UNKNOWN_CODE]" in snap.resolve_message("UNKNOWN_CODE")
    assert "Valor faltante" in snap.resolve_message("BROKEN_TEMPLATE", {"other": 1})


def test_physics_oracle_kinematics_and_resonance_branches() -> None:
    """Evalua todas las ramas ADC/LHC/CMS de inferencia, resonancia y Fail-Closed."""
    oracle = PhysicsOracle(build_synthetic_snapshot(), default_language_iso="es")

    valid = CollisionPayload(pt1=45.6, pt2=45.6, eta1=-2.4, eta2=2.4, phi1=-math.pi, phi2=math.pi)
    assert oracle.evaluate_kinematics(valid)["status"] == "PASS"

    # pT <= 0 y saturacion ADC (> 10000 GeV) deben disparar ERR_KINEMATIC_PT_NON_POSITIVE
    zero_pt = CollisionPayload(pt1=0.0, pt2=45.0, eta1=0.0, eta2=0.0, phi1=0.0, phi2=1.0)
    assert oracle.evaluate_kinematics(zero_pt)["code"] == "ERR_KINEMATIC_PT_NON_POSITIVE"

    adc_pt = CollisionPayload(pt1=12000.0, pt2=45.0, eta1=0.0, eta2=0.0, phi1=0.0, phi2=1.0)
    assert oracle.evaluate_kinematics(adc_pt)["code"] == "ERR_KINEMATIC_PT_NON_POSITIVE"

    high_pt = CollisionPayload(pt1=45.0, pt2=6800.1, eta1=0.0, eta2=0.0, phi1=0.0, phi2=1.0)
    assert oracle.evaluate_kinematics(high_pt)["code"] == "ERR_KINEMATIC_PT_EXCEEDED"

    # Cobertura calorimetrica frontal maxima (|eta| > 5.0) precede a camaras de muones (|eta| > 2.4)
    adc_eta = CollisionPayload(pt1=45.0, pt2=45.0, eta1=5.5, eta2=0.0, phi1=0.0, phi2=1.0)
    adc_eta_decision = oracle.evaluate_kinematics(adc_eta)
    assert adc_eta_decision["code"] == "ERR_GEOMETRIC_ETA_EXCEEDED"
    assert adc_eta_decision["params"]["max_val"] == 5.0

    high_eta = CollisionPayload(pt1=45.0, pt2=45.0, eta1=0.0, eta2=-2.41, phi1=0.0, phi2=1.0)
    high_eta_decision = oracle.evaluate_kinematics(high_eta)
    assert high_eta_decision["code"] == "ERR_GEOMETRIC_ETA_EXCEEDED"
    assert high_eta_decision["params"]["max_val"] == 2.4

    bad_phi = CollisionPayload(pt1=45.0, pt2=45.0, eta1=0.0, eta2=0.0, phi1=3.2, phi2=0.0)
    assert oracle.evaluate_kinematics(bad_phi)["code"] == "ERR_AZIMUTHAL_PHI_OUT_OF_BOUNDS"

    z_match = oracle.evaluate_resonance(91.1876)
    assert z_match["classification"] == "Z_BOSON_CANDIDATE"
    assert z_match["resonance_id"] == 1

    bg_match = oracle.evaluate_resonance(40.0)
    assert bg_match["classification"] == "BACKGROUND"
    assert bg_match["resonance_id"] is None

    with pytest.raises(ValueError):
        oracle.evaluate_resonance(-1.0)

    assert oracle.validate_sensor_id(1) is True
    assert oracle.validate_sensor_id(100) is True
    assert oracle.validate_sensor_id(101) is False
    assert oracle.get_fair_profile("SYNCHROTRON_RADIATION_TELEMETRY").sensor_id_max == 100

    oracle.update_snapshot(build_synthetic_snapshot())

    empty_snap = KnowledgeBaseSnapshot({}, {}, {}, {}, {})
    with pytest.raises(RuntimeError):
        oracle.update_snapshot(empty_snap)

    broken_oracle = PhysicsOracle(empty_snap)
    with pytest.raises(RuntimeError):
        broken_oracle.evaluate_kinematics(valid)

    with pytest.raises(RuntimeError):
        oracle.evaluate_resonance(91.2, particle_code="HIGGS_MISSING")

    with pytest.raises(RuntimeError):
        oracle.validate_sensor_id(10, profile_code="MISSING_PROFILE")

def test_adbc_transport_pool_guards_and_close() -> None:
    """Valida guardas de pool ADBC, cotas max_limit y rechazo tras cierre."""
    with pytest.raises(ValueError):
        AdbcArrowTransport("")
    with pytest.raises(ValueError):
        AdbcArrowTransport("postgresql://u:p@stef-db:5432/db", pool_size=0)
    with pytest.raises(ValueError):
        AdbcArrowTransport("postgresql://u:p@stef-db:5432/db", acquire_timeout_sec=0.0)

    assert AdbcArrowTransport._resolve_limit(None, None) is None
    assert AdbcArrowTransport._resolve_limit(None, 250) == 250
    assert AdbcArrowTransport._resolve_limit(10, 250) == 10

    with pytest.raises(ValueError):
        AdbcArrowTransport._resolve_limit(10, 0)
    with pytest.raises(ValueError):
        AdbcArrowTransport._resolve_limit(0, 10)
    with pytest.raises(ValueError):
        AdbcArrowTransport._resolve_limit(251, 250)

    closed_transport = AdbcArrowTransport("postgresql://u:p@stef-db:5432/db", pool_size=1)
    closed_transport.close()
    with pytest.raises(RuntimeError):
        closed_transport._acquire_connection()


async def test_live_knowledge_base_and_adbc_transport() -> None:
    """Verifica hidratacion real desde PostgreSQL 18, pool ADBC acotado y streaming Arrow IPC."""
    db_cfg = load_db_settings()
    pool = AsyncConnectionPool(db_cfg.uri, open=False)
    await pool.open()
    transport = AdbcArrowTransport(db_cfg.uri, pool_size=2, acquire_timeout_sec=0.05)
    try:
        live_snap = await load_knowledge_base_async(pool)
        assert live_snap.is_ready() is True
        assert "LHC_MAX_SINGLE_PARTICLE_PT_GEV" in live_snap.guardrails
        assert "RAW_SENSOR_PT_CEILING_GEV" in live_snap.guardrails
        assert "RAW_SENSOR_ETA_BOUNDS" in live_snap.guardrails

        with pytest.raises(ValueError):
            transport.fetch_z_boson_arrow_table(limit=0)
        with pytest.raises(ValueError):
            transport.fetch_z_boson_arrow_table(limit=11, max_limit=10)

        tbl_default_cap = transport.fetch_z_boson_arrow_table(limit=None, max_limit=5)
        assert tbl_default_cap.schema.names == ["invariant_mass"]

        tbl_unbounded = transport.fetch_z_boson_arrow_table(limit=None)
        assert tbl_unbounded.schema.names == ["invariant_mass"]

        ipc_bytes = transport.stream_z_boson_ipc_bytes(limit=5, max_limit=10)
        parsed_table = pa.ipc.open_stream(ipc_bytes).read_all()
        assert parsed_table.schema.names == ["invariant_mass"]

        # Valida saturacion acotada del semaforo del pool (2 slots ocupados -> TimeoutError)
        conn_a = transport._acquire_connection()
        conn_b = transport._acquire_connection()
        try:
            with pytest.raises(TimeoutError):
                transport._acquire_connection()
        finally:
            transport._release_connection(conn_b, healthy=True)
            transport._release_connection(conn_a, healthy=True)

        # Valida descarte seguro de conexion ante aborto de cliente HTTP (GeneratorExit)
        stream_gen = transport.iter_z_boson_ipc_chunks(limit=5, max_limit=10)
        first_chunk = next(stream_gen)
        assert len(first_chunk) > 0
        stream_gen.close()

        # Tras aborto, el semaforo debe haberse liberado y el flujo siguiente debe completarse
        post_abort_bytes = transport.stream_z_boson_ipc_bytes(limit=5, max_limit=10)
        assert pa.ipc.open_stream(post_abort_bytes).read_all().schema.names == ["invariant_mass"]

        # Confirma que autocommit=True no deja sesiones ADBC colgadas en 'idle in transaction'
        async with pool.connection() as conn:
            async with conn.cursor() as cur:
                await cur.execute(
                    "SELECT COUNT(*) FROM pg_stat_activity "
                    "WHERE datname = current_database() AND state = 'idle in transaction'"
                )
                row = await cur.fetchone()
                assert row is not None and int(row[0]) == 0

        synthetic_tbl = pa.Table.from_pydict({"invariant_mass": [91.2, 90.9]})
        raw_bytes = serialize_arrow_table_to_ipc(synthetic_tbl)
        assert pa.ipc.open_stream(raw_bytes).read_all().num_rows == 2
    finally:
        transport.close()
        await pool.close()