"""Contratos sintacticos Pydantic v2 compartidos entre Tier-0 (API) y Tier-2 (Worker).

Separacion Estricta de Fronteras (Cero Numeros Magicos):
    1. Este modulo aplica exclusivamente validacion sintactica e integridad
       IEEE-754: bloquea campos desconocidos (extra='forbid') y rechaza
       literales no estandar NaN / Infinity (allow_inf_nan=False) que rompen
       json.dumps() o contaminan calculos vectorizados en Polars.
    2. Ninguna constante fisica ni limite de detector (6800 GeV, |eta| <= 2.4,
       rango de sensores [1..100]) se codifica aqui; todas las cotas de dominio
       se consultan dinamicamente desde PostgreSQL 18 a traves de PhysicsOracle.
"""

from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class TelemetryPayload(BaseModel):
    """Lectura cruda de radiacion ambiental (mSv/h) emitida por un sensor."""

    model_config = ConfigDict(extra="forbid")

    sensor_id: int = Field(description="Identificador entero del sensor en el anillo detector.")
    radiation_level: float = Field(allow_inf_nan=False, description="Nivel de radiacion ambiental en mSv/h.")


class CollisionPayload(BaseModel):
    """Coordenadas cinematicas crudas de un par dimuonico (pt, eta, phi).

    El worker DEBE revalidar cada mensaje extraido de Redis con este mismo
    esquema y con PhysicsOracle: la cola es una frontera de confianza explicita.
    """

    model_config = ConfigDict(extra="forbid")

    pt1: float = Field(allow_inf_nan=False, description="Momento transverso del muon 1 (GeV/c).")
    pt2: float = Field(allow_inf_nan=False, description="Momento transverso del muon 2 (GeV/c).")
    eta1: float = Field(allow_inf_nan=False, description="Pseudorapidez del muon 1.")
    eta2: float = Field(allow_inf_nan=False, description="Pseudorapidez del muon 2.")
    phi1: float = Field(allow_inf_nan=False, description="Angulo azimutal del muon 1 (rad).")
    phi2: float = Field(allow_inf_nan=False, description="Angulo azimutal del muon 2 (rad).")


class CollisionQueuedResponse(BaseModel):
    """Respuesta contractual HTTP 202 emitida tras encolado atomico en Redis."""

    model_config = ConfigDict(extra="forbid")

    status: str = Field(description="Estado de aceptacion en cola FIFO.")
    queue_depth: int = Field(description="Profundidad actual de la cola tras RPUSH atomico.")


class HealthStatusResponse(BaseModel):
    """Contrato de observabilidad para sondeos de disponibilidad (SvcQC.Mon)."""

    model_config = ConfigDict(extra="forbid")

    status: str = Field(description="Estado operativo global de la pasarela Tier-0.")
    guardrails_loaded: int = Field(description="Cantidad de guardarrailes cinematicos activos en RAM.")
    resonances_loaded: int = Field(description="Cantidad de polos de resonancia activos en RAM.")
    i18n_templates_loaded: int = Field(description="Cantidad de plantillas T100 cargadas en RAM.")
    fair_profiles_loaded: int = Field(description="Cantidad de perfiles FAIR JSON-LD cargados en RAM.")
    postgres_ready: bool = Field(default=True, description="Disponibilidad activa del pool PostgreSQL 18 (SELECT 1).")
    redis_ready: bool = Field(default=True, description="Disponibilidad activa del broker Redis (PING).")

class LivenessStatusResponse(BaseModel):
    """Contrato liviano de vitalidad del proceso ASGI (Kubernetes livenessProbe)."""

    model_config = ConfigDict(extra="forbid")

    status: str = Field(description="Estado vital del proceso Tier-0 (alive).")

class TelemetryBoundsMetadata(BaseModel):
    """Cotas fisicas dinamicas del anillo de sensores consultadas desde PostgreSQL 18."""

    model_config = ConfigDict(extra="forbid")

    sensor_id_min: int = Field(description="Identificador minimo valido del anillo de sensores.")
    sensor_id_max: int = Field(description="Identificador maximo valido del anillo de sensores.")
    radiation_min_msvh: float = Field(allow_inf_nan=False, description="Limite inferior fisico de dosis (mSv/h).")
    radiation_max_msvh: float = Field(allow_inf_nan=False, description="Limite superior fisico de dosis (mSv/h).")
    query_row_limit: int = Field(description="Maximo de lecturas devueltas por consulta telemetrica.")

class OracleDecisionResponse(BaseModel):
    """Estructura normalizada de decision emitida por PhysicsOracle."""

    model_config = ConfigDict(extra="forbid")

    status: str = Field(description="Estado de inferencia: PASS, HARD_STOP, OPTIMAL o IGNORED.")
    code: str = Field(description="Codigo canonico SAP T100 asociado a la decision.")
    classification: str = Field(description="Clasificacion fisica resultante.")
    resonance_id: int | None = Field(default=None, description="ID del polo resonante en PostgreSQL 18.")
    params: dict[str, Any] = Field(default_factory=dict, description="Parametros dinamicos para interpolacion T100.")