"""Terminal pasivo Tier-4 (Streamlit) para visualizacion Zero-Copy Apache Arrow IPC.

Arquitectura de Terminal Pasivo (Dumb Terminal) y Cumplimiento EOSC D3.3:
    1. Aislamiento Estricto de Credenciales: este modulo NO importa psycopg ni
       adbc_driver_postgresql y carece de acceso a la red de estado PostgreSQL.
       Toda comunicacion ocurre exclusivamente por HTTP hacia Tier-0 (stef-api).
    2. Deserializacion Zero-Copy: recibe el flujo binario Arrow IPC desde
       GET /physics/z-bosons, mapea los buffers contiguos Float64 con pyarrow
       hacia Polars (pl.from_arrow) y proyecta arreglos NumPy nativos en Plotly
       sin instanciar objetos Pandas.
    3. Trazabilidad FAIR JSON-LD: consume GET /physics/z-bosons/metadata y
       GET /telemetry/{sensor_id} para exponer identificadores persistentes,
       licencias legibles por maquina y procedencia directamente desde Tier-0.
"""

import logging
from typing import Any

import httpx
import plotly.express as px
import plotly.graph_objects as go
import polars as pl
import pyarrow as pa
import streamlit as st

from stef_twin.engine.config import configure_logging, load_ui_settings

logger = logging.getLogger(__name__)


def empty_resonance_dataframe() -> pl.DataFrame:
    """Devuelve un DataFrame Polars tipado vacio cuando no existen eventos."""
    return pl.DataFrame(schema={"invariant_mass": pl.Float64})


def parse_arrow_ipc_to_polars(ipc_bytes: bytes) -> pl.DataFrame:
    """Convierte un flujo binario Apache Arrow IPC en DataFrame Polars sin copia."""
    if not ipc_bytes:
        return empty_resonance_dataframe()
    reader = pa.ipc.open_stream(ipc_bytes)
    arrow_table = reader.read_all()
    if arrow_table.num_rows == 0:
        return empty_resonance_dataframe()
    frame = pl.from_arrow(arrow_table)
    if isinstance(frame, pl.Series):
        return frame.to_frame("invariant_mass")
    return frame


def summarize_resonance_masses(df: pl.DataFrame) -> dict[str, float | int]:
    """Calcula estadisticos descriptivos respetando la regla Anti-Polars-Null."""
    if df.is_empty() or "invariant_mass" not in df.columns:
        return {"count": 0, "mean_gev": 0.0, "min_gev": 0.0, "max_gev": 0.0}

    clean_series = df["invariant_mass"].cast(pl.Float64).fill_null(0.0)
    return {
        "count": int(df.height),
        "mean_gev": float(clean_series.mean() or 0.0),
        "min_gev": float(clean_series.min() or 0.0),
        "max_gev": float(clean_series.max() or 0.0),
    }


def build_resonance_histogram(df: pl.DataFrame, unit_label: str = "GeV/c^2", bins: int = 50) -> go.Figure:
    """Construye el histograma interactivo de masa invariante sobre NumPy nativo."""
    if df.is_empty() or "invariant_mass" not in df.columns:
        return go.Figure()

    mass_array = df["invariant_mass"].cast(pl.Float64).fill_null(0.0).to_numpy()
    safe_bins = max(5, int(bins))
    fig = px.histogram(
        x=mass_array,
        nbins=safe_bins,
        title="Distribucion de Masa Invariante Dimuonica (Candidatos Z-Boson)",
        labels={"x": f"Masa Invariante ({str(unit_label)})", "y": "Conteo de Eventos"},
        color_discrete_sequence=["#00b4d8"],
    )
    fig.update_layout(margin={"l": 32, "r": 32, "t": 56, "b": 32})
    return fig


@st.cache_data(ttl=2)
def fetch_zero_copy_stream(api_url: str, timeout_sec: float) -> tuple[pl.DataFrame, str | None]:
    """Solicita el flujo binario Arrow IPC a la pasarela Tier-0."""
    try:
        with httpx.Client(timeout=float(timeout_sec)) as client:
            response = client.get(f"{str(api_url)}/physics/z-bosons")
            response.raise_for_status()
        return parse_arrow_ipc_to_polars(response.content), None
    except Exception as exc:
        logger.error("Fallo de recepcion Arrow IPC desde Tier-0: %s", str(exc))
        return empty_resonance_dataframe(), str(exc)


@st.cache_data(ttl=10)
def fetch_fair_stream_metadata(api_url: str, timeout_sec: float) -> dict[str, Any]:
    """Recupera el descriptor JSON-LD FAIR del conjunto Z-Boson desde Tier-0."""
    try:
        with httpx.Client(timeout=float(timeout_sec)) as client:
            response = client.get(f"{str(api_url)}/physics/z-bosons/metadata")
            response.raise_for_status()
            data = response.json()
            return data if isinstance(data, dict) else {}
    except Exception as exc:
        logger.warning("No se pudo recuperar descriptor JSON-LD Z-Boson: %s", str(exc))
        return {}


@st.cache_data(ttl=5)
def fetch_sensor_telemetry_jsonld(api_url: str, timeout_sec: float, sensor_id: int) -> tuple[dict[str, Any] | None, str | None]:
    """Consulta el endpoint FAIR JSON-LD de telemetria sincrotron por sensor."""
    try:
        with httpx.Client(timeout=float(timeout_sec)) as client:
            response = client.get(f"{str(api_url)}/telemetry/{int(sensor_id)}")
        if response.status_code == 200:
            return response.json(), None
        return None, f"HTTP {int(response.status_code)}: {response.text}"
    except Exception as exc:
        logger.error("Fallo al consultar telemetria FAIR: %s", str(exc))
        return None, str(exc)

def extract_sensor_bounds(telemetry_meta: dict[str, Any]) -> tuple[int, int, int] | None:
    """Extrae dinamicamente (min_id, max_id, default_id) desde /telemetry/metadata sin numeros magicos."""
    raw_bounds = telemetry_meta.get("sensorBounds")
    if not isinstance(raw_bounds, dict):
        return None
    try:
        sensor_min = int(raw_bounds["sensor_id_min"])
        sensor_max = int(raw_bounds["sensor_id_max"])
    except (KeyError, TypeError, ValueError):
        return None
    if sensor_min <= 0 or sensor_min > sensor_max:
        return None
    sensor_default = int((sensor_min + sensor_max) // 2)
    return sensor_min, sensor_max, sensor_default

@st.cache_data(ttl=10)
def fetch_telemetry_metadata(api_url: str, timeout_sec: float) -> dict[str, Any]:
    """Recupera el descriptor JSON-LD FAIR y cotas dinamicas de sensores desde Tier-0."""
    try:
        with httpx.Client(timeout=float(timeout_sec)) as client:
            response = client.get(f"{str(api_url)}/telemetry/metadata")
            response.raise_for_status()
            data = response.json()
            return data if isinstance(data, dict) else {}
    except Exception as exc:
        logger.warning("No se pudo recuperar metadatos FAIR de telemetria: %s", str(exc))
        return {}

def render_dashboard() -> None:
    """Renderiza el terminal de observabilidad cinematica y telemetria FAIR."""
    configure_logging()
    ui_cfg = load_ui_settings()

    st.set_page_config(page_title="EOSC Gemelo Digital: Cinematica Z-Boson", layout="wide")
    st.title("EOSC Digital Twin: Cinemática del Bosón Z y Telemetría FAIR")

    fair_meta = fetch_fair_stream_metadata(ui_cfg.api_url, ui_cfg.http_timeout_sec)
    telemetry_meta = fetch_telemetry_metadata(ui_cfg.api_url, ui_cfg.http_timeout_sec)
    unit_label = str(fair_meta.get("variableMeasured", {}).get("unitText", "GeV/c^2"))

    tab_physics, tab_fair = st.tabs(
        [
            "Egreso Zero-Copy Arrow IPC (Z-Boson)",
            "Inspector de Interoperabilidad FAIR JSON-LD (EOSC D3.3)",
        ]
    )

    with tab_physics:
        df, stream_err = fetch_zero_copy_stream(ui_cfg.api_url, ui_cfg.http_timeout_sec)
        if stream_err is not None:
            st.error(f"Fallo de enlace con pasarela Tier-0: {stream_err}")
        elif df.is_empty():
            st.warning("No se detectan candidatos Z-Boson aun. Esperando ingesta de Tier-2...")
        else:
            stats = summarize_resonance_masses(df)
            st.success(f"Transmitiendo {stats['count']} eventos resonantes via ADBC / Apache Arrow IPC.")

            col_count, col_mean, col_min, col_max = st.columns(4)
            col_count.metric("Eventos Resonantes", f"{int(stats['count'])}")
            col_mean.metric("Masa Media", f"{float(stats['mean_gev']):.3f} {unit_label}")
            col_min.metric("Masa Minima", f"{float(stats['min_gev']):.3f} {unit_label}")
            col_max.metric("Masa Maxima", f"{float(stats['max_gev']):.3f} {unit_label}")

            bins = st.slider("Resolucion del Histograma (Bins)", min_value=10, max_value=120, value=50, step=5)
            fig = build_resonance_histogram(df, unit_label=unit_label, bins=int(bins))
            st.plotly_chart(fig)

    with tab_fair:
        st.subheader("Descriptor JSON-LD del Flujo Z-Boson")
        if fair_meta:
            st.json(fair_meta)
        else:
            st.info("Descriptor JSON-LD pendiente de conexion con Tier-0.")

        st.subheader("Consulta de Telemetría Sincrotrón (JSON-LD por Sensor)")
        sensor_bounds = extract_sensor_bounds(telemetry_meta)
        if sensor_bounds is None:
            st.warning("Cotas dinamicas de sensores no disponibles desde Tier-0 (/telemetry/metadata).")
        else:
            sensor_min, sensor_max, sensor_default = sensor_bounds
            sensor_id = st.number_input(
                "ID de Sensor",
                min_value=int(sensor_min),
                max_value=int(sensor_max),
                value=int(sensor_default),
                step=1,
            )
            telemetry_doc, tel_err = fetch_sensor_telemetry_jsonld(ui_cfg.api_url, ui_cfg.http_timeout_sec, int(sensor_id))
            if tel_err is not None:
                st.warning(f"Respuesta de telemetría: {tel_err}")
            elif telemetry_doc is not None:
                st.json(telemetry_doc)


if __name__ == "__main__":
    render_dashboard()