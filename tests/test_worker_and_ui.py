"""Pruebas unitarias e integradas para Tier-2 (Worker), Tier-4 (UI) y Simuladores (EOSC D3.1).

Cobertura de Sistemas y Fisica:
    1. worker/consumer.py: revalidacion en frontera de confianza Redis, calculo
       vectorizado de masa invariante (incluyendo estabilidad colineal M = 0.0)
       y drenaje FIFO real hacia PostgreSQL 18 sobre una cola aislada.
    2. ui/app_kinematics.py: parseo Zero-Copy Arrow IPC -> Polars, agregaciones
       protegidas contra nulos y construccion de histogramas Plotly.
    3. sim/beam_simulator.py y sim/telemetry_ingest.py: cursor ciclico, manejo
       resiliente de HTTP 202/422/503 y generacion Box-Muller idempotente.
"""

import json
import math
from dataclasses import replace
from pathlib import Path

import httpx
import psycopg
import pyarrow as pa
import pytest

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
from stef_twin.sim.telemetry_ingest import (
    fetch_telemetry_bounds,
    generate_telemetry_frame,
    run_telemetry_ingestion,
    telemetry_has_rows,
)
from stef_twin.ui.app_kinematics import (
    build_resonance_histogram,
    empty_resonance_dataframe,
    parse_arrow_ipc_to_polars,
    summarize_resonance_masses,
)
from stef_twin.worker.consumer import (
    PhysicsWorkerPool,
    compute_dimuon_batch_kinematics,
    validate_raw_collision_batch,
)
from tests.test_engine_and_oracle import build_synthetic_snapshot

_MOCK_STATUS_QUEUE: list[int] = []


def _mock_beam_handler(request: httpx.Request) -> httpx.Response:
    """Manejador determinista sin clausuras anidadas para httpx.MockTransport."""
    code = _MOCK_STATUS_QUEUE.pop(0) if _MOCK_STATUS_QUEUE else 202
    return httpx.Response(status_code=code, headers={"Retry-After": "0"})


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


async def test_live_worker_pool_drain_and_persist_cleanup() -> None:
    """Verifica BLPOP + LPOP por micro-lotes sobre cola aislada y limpia BD."""
    db_cfg = load_db_settings()
    base_redis = load_redis_settings()
    isolated_redis = replace(base_redis, queue_name="cms_collisions_pytest_isolated")
    worker_cfg = WorkerSettings(num_workers=1, batch_size=4, backoff_initial_sec=0.1, backoff_max_sec=0.2)

    pool = PhysicsWorkerPool(worker_cfg=worker_cfg, db_cfg=db_cfg, redis_cfg=isolated_redis)
    with pytest.raises(RuntimeError):
        await pool.drain_and_persist_batch(worker_id=0)

    await pool.startup()
    marker_pt = 45.5938123
    try:
        await pool.redis_client.delete(isolated_redis.queue_name)
        msg_z = json.dumps({"pt1": marker_pt, "pt2": 45.5938, "eta1": 0.0, "eta2": 0.0, "phi1": 0.0, "phi2": math.pi})
        msg_bg = json.dumps({"pt1": marker_pt, "pt2": 12.0, "eta1": 0.0, "eta2": 0.0, "phi1": 0.0, "phi2": 1.0})
        await pool.redis_client.rpush(isolated_redis.queue_name, msg_z, msg_bg)

        persisted = await pool.drain_and_persist_batch(worker_id=0)
        assert persisted == 2

        empty_drain = await pool.drain_and_persist_batch(worker_id=0)
        assert empty_drain == 0
    finally:
        await pool.redis_client.delete(isolated_redis.queue_name)
        await pool.shutdown()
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


async def test_beam_simulator_csv_cursor_and_backpressure(tmp_path: Path) -> None:
    """Verifica carga CSV, cursor circular y manejo de HTTP 202/422/503."""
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

    live_totals = await run_beam_simulation(csv_path=str(csv_file), max_batches=1)
    assert live_totals["batches"] == 1
    assert live_totals["queued"] + live_totals["rejected"] > 0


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