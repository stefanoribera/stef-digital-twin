"""Pruebas unitarias e integradas para Tier-2 (Worker), Tier-4 (UI) y Simuladores (EOSC D3.1).

Cobertura de Sistemas y Fisica:
    1. worker/consumer.py: validacion y enrutamiento DLQ sobre Redis 8 Streams,
       calculo vectorizado de masa invariante (incluyendo estabilidad colineal
       M = 0.0), recuperacion XAUTOCLAIM de PEL, recarga Pub/Sub y latido POSIX.
    2. ui/app_kinematics.py: parseo Zero-Copy Arrow IPC -> Polars, agregaciones
       protegidas contra nulos, cotas dinamicas de sensores y histogramas Plotly.
    3. sim/beam_simulator.py y sim/telemetry_ingest.py: cursor ciclico, manejo
       resiliente de HTTP 202/422/503 y generacion Box-Muller idempotente.
"""

import asyncio
import json
import math
import time
from dataclasses import replace
from pathlib import Path

import httpx
import psycopg
import pyarrow as pa
import pytest

import stef_twin.sim.beam_simulator as beam_simulator_mod
import stef_twin.ui.app_kinematics as ui_mod
from stef_twin.engine.adbc_transport import serialize_arrow_table_to_ipc
from stef_twin.engine.config import WorkerSettings, load_db_settings, load_redis_settings
from stef_twin.engine.physics_oracle import PhysicsOracle
from stef_twin.sim.beam_simulator import (
    dispatch_beam_batch,
    fire_collision_event,
    load_dimuon_kinematics,
    run_beam_simulation,
    slice_cyclic_batch,
)
from stef_twin.sim.perf_gate import (
    PerfThresholds,
    compute_percentile_ms,
    evaluate_perf_gate,
    execute_single_probe,
    run_perf_gate,
)
from stef_twin.sim.telemetry_ingest import (
    fetch_telemetry_bounds,
    generate_telemetry_frame,
    run_telemetry_ingestion,
    telemetry_has_rows,
)
from stef_twin.ui.app_kinematics import (
    build_resonance_histogram,
    empty_resonance_dataframe,
    extract_sensor_bounds,
    fetch_fair_stream_metadata,
    fetch_sensor_telemetry_jsonld,
    fetch_telemetry_metadata,
    fetch_zero_copy_stream,
    parse_arrow_ipc_to_polars,
    summarize_resonance_masses,
)
from stef_twin.worker.consumer import (
    PhysicsWorkerPool,
    compute_dimuon_batch_kinematics,
    is_heartbeat_fresh,
    partition_stream_entries,
    validate_raw_collision_batch,
)
from tests.test_engine_and_oracle import build_synthetic_snapshot

_MOCK_STATUS_QUEUE: list[int] = []


def _mock_beam_handler(request: httpx.Request) -> httpx.Response:
    """Manejador determinista sin clausuras anidadas para httpx.MockTransport."""
    code = _MOCK_STATUS_QUEUE.pop(0) if _MOCK_STATUS_QUEUE else 202
    return httpx.Response(status_code=code, headers={"Retry-After": "0"})


class _MockBeamAsyncClient(httpx.AsyncClient):
    """Cliente HTTP asincrono de nivel superior para aislar run_beam_simulation de la red."""

    def __init__(self, *args: object, **kwargs: object) -> None:
        kwargs.pop("limits", None)
        kwargs.pop("timeout", None)
        super().__init__(transport=httpx.MockTransport(_mock_beam_handler))


def _mock_ui_handler(request: httpx.Request) -> httpx.Response:
    """Manejador determinista de endpoints Tier-0 para pruebas unitarias de Tier-4."""
    path = request.url.path
    if path == "/physics/z-bosons":
        tbl = pa.Table.from_pydict({"invariant_mass": [91.1, 91.3]})
        return httpx.Response(status_code=200, content=serialize_arrow_table_to_ipc(tbl))
    if path == "/physics/z-bosons/metadata":
        return httpx.Response(status_code=200, json={"name": "Z-Boson", "license": "https://creativecommons.org/publicdomain/zero/1.0/"})
    if path == "/telemetry/metadata":
        return httpx.Response(status_code=200, json={"sensorBounds": {"sensor_id_min": 1, "sensor_id_max": 100}})
    if path == "/telemetry/50":
        return httpx.Response(status_code=200, json={"sensorId": 50, "data": []})
    if path == "/telemetry/99":
        return httpx.Response(status_code=404, text="Not found")
    return httpx.Response(status_code=500, text="Server error")


class _MockUiSyncClient(httpx.Client):
    """Cliente HTTP sincrono mockeado de nivel superior para Tier-4 UI."""

    def __init__(self, *args: object, **kwargs: object) -> None:
        kwargs.pop("timeout", None)
        super().__init__(transport=httpx.MockTransport(_mock_ui_handler))


class _FailingUiSyncClient(httpx.Client):
    """Cliente HTTP sincrono que simula indisponibilidad de Tier-0."""

    def __init__(self, *args: object, **kwargs: object) -> None:
        kwargs.pop("timeout", None)
        super().__init__()

    def get(self, *args: object, **kwargs: object) -> httpx.Response:
        raise httpx.ConnectError("Connection refused")


async def _fail_ensure_group() -> None:
    """Simula error al crear el Consumer Group en startup."""
    raise RuntimeError("Redis group error")


def test_worker_validation_and_collinear_kinematics() -> None:
    """Verifica filtrado de mensajes corruptos/ilegales y estabilidad colineal."""
    oracle = PhysicsOracle(build_synthetic_snapshot(), default_language_iso="es")

    raw_batch = [
        "{bad_json",
        json.dumps({"pt1": 7500.0, "pt2": 40.0, "eta1": 0.0, "eta2": 0.0, "phi1": 0.0, "phi2": 1.0}),
        json.dumps({"pt1": 45.5938, "pt2": 45.5938, "eta1": 0.0, "eta2": 0.0, "phi1": 0.0, "phi2": math.pi}),
        json.dumps({"pt1": 30.0, "pt2": 30.0, "eta1": 1.1, "eta2": 1.1, "phi1": 0.5, "phi2": 0.5}),
    ]
    valid = validate_raw_collision_batch(raw_batch, oracle, worker_id=1)
    assert len(valid) == 2

    assert compute_dimuon_batch_kinematics([], oracle) == []
    rows = compute_dimuon_batch_kinematics(valid, oracle)
    assert len(rows) == 2

    # Par opuesto en phi=pi reproduce exactamente el polo del Boson Z0 (91.1876 GeV)
    assert math.isclose(rows[0][6], 91.1876, rel_tol=1e-5)
    assert rows[0][7] is True
    assert rows[0][9] == 1

    # Par colineal identico (d_eta=0, d_phi=0) debe producir 0.0 finito, nunca NaN
    assert rows[1][6] == 0.0
    assert rows[1][7] is False
    assert rows[1][9] is None


def test_partition_stream_entries_and_heartbeat(tmp_path: Path) -> None:
    """Verifica particionado Stream/DLQ y validacion del archivo de latido POSIX."""
    oracle = PhysicsOracle(build_synthetic_snapshot(), default_language_iso="es")
    valid_json = json.dumps({"pt1": 45.5938, "pt2": 45.5938, "eta1": 0.0, "eta2": 0.0, "phi1": 0.0, "phi2": math.pi})
    hard_stop_json = json.dumps({"pt1": 7500.0, "pt2": 40.0, "eta1": 0.0, "eta2": 0.0, "phi1": 0.0, "phi2": 1.0})

    entries = [
        ("1-0", {}),
        ("2-0", {"payload": "{bad_json"}),
        ("3-0", {"payload": hard_stop_json}),
        ("4-0", {"payload": valid_json}),
    ]
    valid_items, dlq_items = partition_stream_entries(entries, oracle, worker_id=2)
    assert len(valid_items) == 1
    assert valid_items[0][0] == "4-0"
    assert len(dlq_items) == 3
    assert dlq_items[0] == ("1-0", "ERR_MISSING_PAYLOAD", "")
    assert dlq_items[1] == ("2-0", "ERR_SCHEMA_VALIDATION", "{bad_json")
    assert dlq_items[2][0] == "3-0"
    assert dlq_items[2][1].startswith("ERR_")

    hb_file = tmp_path / "worker_heartbeat"
    assert is_heartbeat_fresh(str(hb_file), max_age_sec=30.0) is False

    hb_file.write_text("not_a_number\n", encoding="utf-8")
    assert is_heartbeat_fresh(str(hb_file), max_age_sec=30.0) is False

    hb_file.write_text("nan\n", encoding="utf-8")
    assert is_heartbeat_fresh(str(hb_file), max_age_sec=30.0) is False

    hb_file.write_text(f"{time.time() - 120.0:.3f}\n", encoding="utf-8")
    assert is_heartbeat_fresh(str(hb_file), max_age_sec=30.0) is False

    hb_file.write_text(f"{time.time():.3f}\n", encoding="utf-8")
    assert is_heartbeat_fresh(str(hb_file), max_age_sec=30.0) is True


async def test_live_worker_pool_drain_and_persist_cleanup(tmp_path: Path) -> None:
    """Verifica XREADGROUP, DLQ, XAUTOCLAIM y Pub/Sub sobre Redis 8 Streams aislado."""
    db_cfg = load_db_settings()
    base_redis = load_redis_settings()
    isolated_redis = replace(
        base_redis,
        stream_name="cms_collisions_stream_pytest_isolated",
        dlq_stream_name="cms_collisions_dlq_pytest_isolated",
        consumer_group="stef_compute_workers_pytest_isolated",
        kb_reload_channel="stef_kb_reload_pytest_isolated",
        claim_idle_ms=1,
    )
    hb_path = str(tmp_path / "live_worker_heartbeat")
    worker_cfg = WorkerSettings(
        num_workers=1,
        batch_size=8,
        backoff_initial_sec=0.1,
        backoff_max_sec=0.2,
        heartbeat_path=hb_path,
    )

    pool = PhysicsWorkerPool(worker_cfg=worker_cfg, db_cfg=db_cfg, redis_cfg=isolated_redis)
    with pytest.raises(RuntimeError):
        await pool.drain_and_persist_batch(worker_id=0)
    with pytest.raises(RuntimeError):
        await pool.reclaim_stale_entries(worker_id=0)

    await pool.startup()
    marker_pt = 45.5938123
    listener_task: asyncio.Task[None] | None = None
    try:
        await pool.redis_client.delete(isolated_redis.stream_name, isolated_redis.dlq_stream_name)
        await pool.ensure_consumer_group()

        # Verifica autorecuperacion ante NOGROUP en stream sin grupo consumidor
        await pool.redis_client.xgroup_destroy(isolated_redis.stream_name, isolated_redis.consumer_group)
        assert await pool.drain_and_persist_batch(worker_id=0) == 0

        msg_z = json.dumps({"pt1": marker_pt, "pt2": 45.5938, "eta1": 0.0, "eta2": 0.0, "phi1": 0.0, "phi2": math.pi})
        msg_bg = json.dumps({"pt1": marker_pt, "pt2": 12.0, "eta1": 0.0, "eta2": 0.0, "phi1": 0.0, "phi2": 1.0})
        msg_hard_stop = json.dumps({"pt1": 7500.0, "pt2": 40.0, "eta1": 0.0, "eta2": 0.0, "phi1": 0.0, "phi2": 1.0})

        await pool.redis_client.xadd(isolated_redis.stream_name, {"payload": msg_z})
        await pool.redis_client.xadd(isolated_redis.stream_name, {"payload": msg_bg})
        await pool.redis_client.xadd(isolated_redis.stream_name, {"payload": "{bad_json"})
        await pool.redis_client.xadd(isolated_redis.stream_name, {"payload": msg_hard_stop})

        persisted = await pool.drain_and_persist_batch(worker_id=0)
        assert persisted == 2
        assert await pool.redis_client.xlen(isolated_redis.dlq_stream_name) == 2
        assert await pool.redis_client.xlen(isolated_redis.stream_name) == 0
        pending_info = await pool.redis_client.xpending(isolated_redis.stream_name, isolated_redis.consumer_group)
        assert int(pending_info["pending"]) == 0
        assert await pool.drain_and_persist_batch(worker_id=0) == 0

        # Simula caida de otro consumidor dejando 1 entrada pendiente en PEL para XAUTOCLAIM
        assert await pool.reclaim_stale_entries(worker_id=0) == 0
        await pool.redis_client.xadd(isolated_redis.stream_name, {"payload": msg_z})
        stolen = await pool.redis_client.xreadgroup(
            groupname=isolated_redis.consumer_group,
            consumername="crashed-worker-99",
            streams={isolated_redis.stream_name: ">"},
            count=1,
        )
        assert len(stolen) == 1
        await asyncio.sleep(0.02)

        reclaimed = await pool.reclaim_stale_entries(worker_id=0)
        assert reclaimed == 1
        assert await pool.redis_client.xlen(isolated_redis.stream_name) == 0
        pending_after = await pool.redis_client.xpending(isolated_redis.stream_name, isolated_redis.consumer_group)
        assert int(pending_after["pending"]) == 0

        # Recarga directa y via Pub/Sub _kb_reload_listener
        await pool.reload_knowledge_base()
        assert pool.oracle is not None

        listener_task = asyncio.create_task(pool._kb_reload_listener())
        await asyncio.sleep(0.05)
        receivers = await pool.redis_client.publish(isolated_redis.kb_reload_channel, "reload")
        assert int(receivers) >= 1
        await asyncio.sleep(0.1)
        pool.shutdown_event.set()
        await asyncio.wait_for(listener_task, timeout=3.0)
        assert is_heartbeat_fresh(hb_path, max_age_sec=30.0) is True
    finally:
        if listener_task is not None and not listener_task.done():
            pool.shutdown_event.set()
            listener_task.cancel()
            await asyncio.gather(listener_task, return_exceptions=True)
        await pool.redis_client.delete(isolated_redis.stream_name, isolated_redis.dlq_stream_name)
        await pool.shutdown()
        assert is_heartbeat_fresh(hb_path, max_age_sec=30.0) is False
        with psycopg.connect(db_cfg.uri) as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM public.physics_events WHERE pt1 = %s", (float(marker_pt),))
            conn.commit()


def test_ui_zero_copy_arrow_parsing_and_plotly_histogram() -> None:
    """Evalua funciones puras del terminal pasivo Tier-4 sin sesion navegador."""
    empty_df = empty_resonance_dataframe()
    assert empty_df.is_empty()
    assert parse_arrow_ipc_to_polars(b"").is_empty()
    assert summarize_resonance_masses(empty_df)["count"] == 0
    assert len(build_resonance_histogram(empty_df).data) == 0

    empty_tbl = pa.Table.from_arrays([pa.array([], type=pa.float64())], names=["invariant_mass"])
    assert parse_arrow_ipc_to_polars(serialize_arrow_table_to_ipc(empty_tbl)).is_empty()

    populated_tbl = pa.Table.from_pydict({"invariant_mass": [90.5, 91.2, None, 91.9]})
    df = parse_arrow_ipc_to_polars(serialize_arrow_table_to_ipc(populated_tbl))
    stats = summarize_resonance_masses(df)
    assert stats["count"] == 4
    assert math.isclose(float(stats["max_gev"]), 91.9, rel_tol=1e-6)

    fig = build_resonance_histogram(df, unit_label="GeV/c^2", bins=25)
    assert len(fig.data) == 1


def test_ui_extract_sensor_bounds() -> None:
    """Valida extraccion dinamica de cotas de sensores FAIR sin numeros magicos."""
    assert extract_sensor_bounds({"sensorBounds": {"sensor_id_min": 1, "sensor_id_max": 100}}) == (1, 100, 50)
    assert extract_sensor_bounds({}) is None
    assert extract_sensor_bounds({"sensorBounds": "invalid"}) is None
    assert extract_sensor_bounds({"sensorBounds": {"sensor_id_min": 1}}) is None
    assert extract_sensor_bounds({"sensorBounds": {"sensor_id_min": "abc", "sensor_id_max": 10}}) is None
    assert extract_sensor_bounds({"sensorBounds": {"sensor_id_min": 0, "sensor_id_max": 10}}) is None
    assert extract_sensor_bounds({"sensorBounds": {"sensor_id_min": 25, "sensor_id_max": 10}}) is None


async def test_beam_simulator_csv_cursor_and_backpressure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verifica carga CSV, cursor circular y manejo de HTTP 202/422/503 de forma hermetica."""
    csv_file = tmp_path / "dimuon_sample.csv"
    csv_file.write_text(
        "pt1,eta1,phi1,pt2,eta2,phi2\n45.6,0.0,0.0,45.6,0.0,3.14159\n50.0,2.9,0.0,40.0,0.0,1.0\n",
        encoding="utf-8",
    )
    events = load_dimuon_kinematics(str(csv_file))
    assert len(events) == 2

    empty_csv = tmp_path / "empty.csv"
    empty_csv.write_text("pt1,eta1,phi1,pt2,eta2,phi2\n", encoding="utf-8")
    with pytest.raises(ValueError):
        load_dimuon_kinematics(str(empty_csv))

    with pytest.raises(ValueError):
        slice_cyclic_batch([], 0, 2)

    batch_1, cur_1 = slice_cyclic_batch(events, 0, 3)
    assert len(batch_1) == 3
    assert cur_1 == 1

    _MOCK_STATUS_QUEUE.clear()
    _MOCK_STATUS_QUEUE.extend([202, 422, 503, 202, 503, 503])
    transport = httpx.MockTransport(_mock_beam_handler)
    async with httpx.AsyncClient(transport=transport) as client:
        summary = await dispatch_beam_batch(client, "http://stef-api:8000/collision", {"X-API-Key": "k"}, batch_1)
        exhausted = await fire_collision_event(
            client,
            "http://stef-api:8000/collision",
            {"X-API-Key": "k"},
            events[0],
            max_retries=2,
        )

    assert summary == {"queued": 2, "rejected": 1, "backpressure": 0}
    assert exhausted == "BACKPRESSURE"

    _MOCK_STATUS_QUEUE.clear()
    _MOCK_STATUS_QUEUE.extend([202, 422])
    monkeypatch.setenv("BEAM_BATCH_SIZE", "2")
    monkeypatch.setattr(beam_simulator_mod.httpx, "AsyncClient", _MockBeamAsyncClient)
    isolated_totals = await run_beam_simulation(csv_path=str(csv_file), max_batches=1)
    assert isolated_totals["batches"] == 1
    assert isolated_totals["queued"] == 1
    assert isolated_totals["rejected"] == 1


async def test_worker_pool_run_and_startup_failures(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Verifica bucle run(), apagado cooperativo, recarga inicial sin oracle y limpieza ante fallo en startup."""
    db_cfg = load_db_settings()
    base_redis = load_redis_settings()
    isolated_redis = replace(
        base_redis,
        stream_name="cms_collisions_stream_pytest_run",
        dlq_stream_name="cms_collisions_dlq_pytest_run",
        consumer_group="stef_compute_workers_pytest_run",
        kb_reload_channel="stef_kb_reload_pytest_run",
        claim_idle_ms=10,
    )
    worker_cfg = WorkerSettings(
        num_workers=1,
        batch_size=4,
        backoff_initial_sec=0.05,
        backoff_max_sec=0.1,
        heartbeat_path=str(tmp_path / "run_worker_heartbeat"),
    )

    failing_pool = PhysicsWorkerPool(worker_cfg=worker_cfg, db_cfg=db_cfg, redis_cfg=isolated_redis)
    with pytest.raises(RuntimeError):
        await failing_pool._process_stream_entries([("1-0", {"payload": "{}"})], worker_id=0)

    monkeypatch.setattr(failing_pool, "ensure_consumer_group", _fail_ensure_group)
    with pytest.raises(RuntimeError):
        await failing_pool.startup()

    pool = PhysicsWorkerPool(worker_cfg=worker_cfg, db_cfg=db_cfg, redis_cfg=isolated_redis)
    await pool.db_pool.open()
    try:
        await pool.reload_knowledge_base()
        assert pool.oracle is not None
    finally:
        await pool.db_pool.close()
        await pool.redis_client.aclose()

    live_pool = PhysicsWorkerPool(worker_cfg=worker_cfg, db_cfg=db_cfg, redis_cfg=isolated_redis)
    run_task = asyncio.create_task(live_pool.run())
    try:
        await asyncio.sleep(0.25)
        live_pool.shutdown_event.set()
        await asyncio.wait_for(run_task, timeout=3.0)
    finally:
        if not run_task.done():
            run_task.cancel()
            await asyncio.gather(run_task, return_exceptions=True)
        cleanup_redis = replace(isolated_redis)
        cleanup_pool = PhysicsWorkerPool(worker_cfg=worker_cfg, db_cfg=db_cfg, redis_cfg=cleanup_redis)
        await cleanup_pool.redis_client.delete(isolated_redis.stream_name, isolated_redis.dlq_stream_name)
        await cleanup_pool.redis_client.aclose()
        await cleanup_pool.db_pool.close()


def test_ui_http_clients_and_error_fallbacks(monkeypatch: pytest.MonkeyPatch) -> None:
    """Cubre clientes HTTP cacheados Tier-4 y respaldos de error sin servidor Streamlit."""
    fetch_zero_copy_stream.clear()
    fetch_fair_stream_metadata.clear()
    fetch_sensor_telemetry_jsonld.clear()
    fetch_telemetry_metadata.clear()

    monkeypatch.setattr(ui_mod.httpx, "Client", _MockUiSyncClient)
    df, err = fetch_zero_copy_stream("http://mock-api", 2.0)
    assert err is None and df.height == 2
    assert fetch_fair_stream_metadata("http://mock-api", 2.0)["name"] == "Z-Boson"
    assert fetch_telemetry_metadata("http://mock-api", 2.0)["sensorBounds"]["sensor_id_max"] == 100
    tel_ok, tel_err = fetch_sensor_telemetry_jsonld("http://mock-api", 2.0, 50)
    assert tel_err is None and tel_ok is not None and tel_ok["sensorId"] == 50
    tel_404, tel_404_err = fetch_sensor_telemetry_jsonld("http://mock-api", 2.0, 99)
    assert tel_404 is None and tel_404_err is not None and "HTTP 404" in tel_404_err

    fetch_zero_copy_stream.clear()
    fetch_fair_stream_metadata.clear()
    fetch_sensor_telemetry_jsonld.clear()
    fetch_telemetry_metadata.clear()

    monkeypatch.setattr(ui_mod.httpx, "Client", _FailingUiSyncClient)
    df_err, msg_err = fetch_zero_copy_stream("http://down-api", 2.0)
    assert df_err.is_empty() and msg_err is not None
    assert fetch_fair_stream_metadata("http://down-api", 2.0) == {}
    assert fetch_telemetry_metadata("http://down-api", 2.0) == {}
    tel_down, tel_down_err = fetch_sensor_telemetry_jsonld("http://down-api", 2.0, 50)
    assert tel_down is None and tel_down_err is not None


def test_telemetry_ingest_polars_generator_and_idempotency() -> None:
    """Verifica generacion Box-Muller sin NumPy y guarda O(1) de idempotencia."""
    db_cfg = load_db_settings()
    s_min, s_max, r_min, r_max = fetch_telemetry_bounds(db_cfg.uri)
    assert s_min == 1 and s_max == 100

    with pytest.raises(ValueError):
        generate_telemetry_frame(0, s_min, s_max, r_min, r_max, 15.0, 2.5)

    df = generate_telemetry_frame(16, s_min, s_max, r_min, r_max, 15.0, 2.5, seed=99)
    assert df.height == 16
    assert int(df["sensor_id"].min() or 0) >= s_min
    assert int(df["sensor_id"].max() or 0) <= s_max
    assert float(df["radiation_level"].min() or 0.0) >= r_min

    assert telemetry_has_rows(db_cfg.uri) is True
    assert run_telemetry_ingestion(num_rows=10, force=False) == 0


async def test_perf_gate_metrics_and_live_bounded_burst() -> None:
    """Verifica calculos de percentil, reglas SLA [SvcQC.Per] y rafaga acotada contra Tier-0."""
    with pytest.raises(ValueError):
        compute_percentile_ms([], 95.0)
    with pytest.raises(ValueError):
        compute_percentile_ms([1.0], 101.0)
    assert compute_percentile_ms([5.0], 95.0) == 5.0
    assert math.isclose(compute_percentile_ms([10.0, 20.0, 30.0, 40.0], 50.0), 25.0, rel_tol=1e-6)
    assert compute_percentile_ms([10.0, 20.0, 30.0], 50.0) == 20.0

    strict_sla = PerfThresholds(max_p95_ms=50.0, max_pg_conns=20)
    ok_verdict = evaluate_perf_gate([5.0, 10.0, 15.0], [200, 200, 200], pg_conns=4, pg_idle=0, sla=strict_sla)
    assert ok_verdict["passed"] is True
    assert ok_verdict["failures"] == []

    bad_verdict = evaluate_perf_gate([80.0, 90.0], [200, 500], pg_conns=25, pg_idle=1, sla=strict_sla)
    assert bad_verdict["passed"] is False
    assert len(bad_verdict["failures"]) == 4

    async with httpx.AsyncClient(transport=httpx.MockTransport(_mock_ui_handler)) as mock_client:
        latency_ms, status = await execute_single_probe(mock_client, asyncio.Semaphore(1), "http://mock-api/telemetry/50")
    assert status == 200 and latency_ms >= 0.0

    verdict = await run_perf_gate(total=15, conc=5, sla=PerfThresholds(max_p95_ms=1000.0, max_pg_conns=20))
    assert verdict["passed"] is True
    assert verdict["http_5xx"] == 0
    assert verdict["pg_total_conns"] <= 20
    assert verdict["pg_idle_in_tx"] == 0