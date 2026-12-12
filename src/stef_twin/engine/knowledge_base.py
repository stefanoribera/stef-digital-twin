"""Cargador asincrono O(1) en RAM de la Base de Conocimiento en PostgreSQL 18.

Arquitectura Bipartita (Cero Numeros Magicos):
    Reemplaza el antiguo archivo YAML estatico por una instantanea inmutable
    (KnowledgeBaseSnapshot) hidratada una sola vez en el arranque ASGI/Worker
    desde los esquemas core y physics de PostgreSQL 18 mediante psycopg_pool.

    - Cero consultas SQL en la ruta critica de ingesta (POST /collision).
    - Fallo cerrado (Fail-Closed): si la base carece de guardarrailes o polos
      activos, el cargador aborta el arranque con RuntimeError.
"""

import logging
from dataclasses import dataclass
from datetime import date
from typing import Any

from psycopg_pool import AsyncConnectionPool

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class KinematicGuardrail:
    """Regla inmutable de cota cinematica o geometrica del detector CMS/LHC."""

    guardrail_id: int
    guardrail_code: str
    min_value: float
    max_value: float
    is_min_inclusive: bool
    is_max_inclusive: bool
    unit_of_measure: str
    violation_code: str


@dataclass(frozen=True)
class ParticleResonance:
    """Polo inmutable de masa invariante relativista del Modelo Estandar."""

    resonance_id: int
    particle_code: str
    particle_name: str
    rest_mass_gev: float
    mass_tolerance_gev: float
    classification_label: str
    match_code: str
    background_code: str


@dataclass(frozen=True)
class FairDatasetProfile:
    """Perfil inmutable de metadatos FAIR JSON-LD (EOSC-Synergy D3.3)."""

    dataset_profile_code: str
    jsonld_context_url: str
    jsonld_dataset_type: str
    persistent_id_uri_template: str
    dataset_title_template: str
    dataset_description: str
    license_url: str
    creator_name: str
    publisher_name: str
    keywords: tuple[str, ...]
    provenance_statement: str
    measurement_unit_text: str
    measurement_unit_code: str
    sensor_id_min: int
    sensor_id_max: int
    radiation_min_msvh: float
    radiation_max_msvh: float
    query_row_limit: int
    date_published: date | None = None
    unit_uri: str | None = None
    source_dataset_doi: str | None = None


@dataclass(frozen=True)
class KnowledgeBaseSnapshot:
    """Instantanea inmutable en memoria RAM de reglas fisicas, T100 y FAIR."""

    guardrails: dict[str, KinematicGuardrail]
    resonances: dict[str, ParticleResonance]
    i18n_templates: dict[str, dict[str, str]]
    default_templates: dict[str, str]
    fair_profiles: dict[str, FairDatasetProfile]

    def is_ready(self) -> bool:
        """Verifica que existan guardarrailes y polos de resonancia activos."""
        return len(self.guardrails) > 0 and len(self.resonances) > 0

    def resolve_message(self, code: str, params: dict[str, Any] | None = None, language_iso: str = "es") -> str:
        """Resuelve un codigo canonico T100 a su plantilla localizada en O(1)."""
        lang_key = str(language_iso).strip().lower()
        lang_map = self.i18n_templates.get(lang_key, {})
        template = lang_map.get(code) or self.default_templates.get(code)
        if not template:
            logger.warning("Plantilla T100 ausente para el codigo: %s", code)
            return f"[{code}] Mensaje de sistema no registrado."
        if not params:
            return str(template)
        try:
            return str(template).format(**params)
        except (KeyError, ValueError) as exc:
            logger.error("Error de interpolacion T100 para %s: %s", code, str(exc))
            return str(template)


async def load_knowledge_base_async(pool: AsyncConnectionPool) -> KnowledgeBaseSnapshot:
    """Hidrata la instantanea completa desde PostgreSQL 18 en una sola conexion."""
    guardrails_sql = """
        SELECT
            g.guardrail_id,
            g.guardrail_code,
            g.min_value,
            g.max_value,
            g.is_min_inclusive,
            g.is_max_inclusive,
            g.unit_of_measure,
            c.system_response_code_value
        FROM physics.kinematic_guardrails g
        JOIN core.system_response_codes c
            ON g.violation_response_code_id = c.system_response_code_id
        WHERE g.is_guardrail_active = TRUE
    """

    resonances_sql = """
        SELECT
            r.resonance_id,
            r.particle_code,
            r.particle_name,
            r.rest_mass_gev,
            r.mass_tolerance_gev,
            r.classification_label,
            cm.system_response_code_value AS match_code,
            cb.system_response_code_value AS background_code
        FROM physics.particle_resonances r
        JOIN core.system_response_codes cm
            ON r.match_response_code_id = cm.system_response_code_id
        JOIN core.system_response_codes cb
            ON r.background_response_code_id = cb.system_response_code_id
        WHERE r.is_resonance_active = TRUE
    """

    default_codes_sql = """
        SELECT
            system_response_code_value,
            system_response_default_template
        FROM core.system_response_codes
    """

    translations_sql = """
        SELECT
            l.language_iso_code,
            c.system_response_code_value,
            t.system_response_translation_template
        FROM core.system_response_translations t
        JOIN core.system_response_codes c
            ON t.system_response_code_id = c.system_response_code_id
        JOIN core.languages l
            ON t.language_id = l.language_id
        WHERE l.is_language_active = TRUE
    """

    fair_profiles_sql = """
        SELECT
            dataset_profile_code,
            jsonld_context_url,
            jsonld_dataset_type,
            persistent_id_uri_template,
            dataset_title_template,
            dataset_description,
            license_url,
            creator_name,
            publisher_name,
            keywords_csv,
            provenance_statement,
            measurement_unit_text,
            measurement_unit_code,
            sensor_id_min,
            sensor_id_max,
            radiation_min_msvh,
            radiation_max_msvh,
            query_row_limit,
            date_published,
            unit_uri,
            source_dataset_doi
        FROM core.fair_dataset_profiles
        WHERE is_profile_active = TRUE
    """

    guardrails: dict[str, KinematicGuardrail] = {}
    resonances: dict[str, ParticleResonance] = {}
    default_templates: dict[str, str] = {}
    i18n_templates: dict[str, dict[str, str]] = {}
    fair_profiles: dict[str, FairDatasetProfile] = {}

    async with pool.connection() as conn:
        async with conn.cursor() as cur:
            await cur.execute(guardrails_sql)
            for row in await cur.fetchall():
                rule = KinematicGuardrail(
                    guardrail_id=int(row[0]),
                    guardrail_code=str(row[1]),
                    min_value=float(row[2]),
                    max_value=float(row[3]),
                    is_min_inclusive=bool(row[4]),
                    is_max_inclusive=bool(row[5]),
                    unit_of_measure=str(row[6]),
                    violation_code=str(row[7]),
                )
                guardrails[rule.guardrail_code] = rule

            await cur.execute(resonances_sql)
            for row in await cur.fetchall():
                res = ParticleResonance(
                    resonance_id=int(row[0]),
                    particle_code=str(row[1]),
                    particle_name=str(row[2]),
                    rest_mass_gev=float(row[3]),
                    mass_tolerance_gev=float(row[4]),
                    classification_label=str(row[5]),
                    match_code=str(row[6]),
                    background_code=str(row[7]),
                )
                resonances[res.particle_code] = res

            await cur.execute(default_codes_sql)
            for row in await cur.fetchall():
                default_templates[str(row[0])] = str(row[1])

            await cur.execute(translations_sql)
            for row in await cur.fetchall():
                lang = str(row[0]).strip().lower()
                if lang not in i18n_templates:
                    i18n_templates[lang] = {}
                i18n_templates[lang][str(row[1])] = str(row[2])

            await cur.execute(fair_profiles_sql)
            for row in await cur.fetchall():
                raw_keywords = [k.strip() for k in str(row[9]).split(",") if k.strip()]
                profile = FairDatasetProfile(
                    dataset_profile_code=str(row[0]),
                    jsonld_context_url=str(row[1]),
                    jsonld_dataset_type=str(row[2]),
                    persistent_id_uri_template=str(row[3]),
                    dataset_title_template=str(row[4]),
                    dataset_description=str(row[5]),
                    license_url=str(row[6]),
                    creator_name=str(row[7]),
                    publisher_name=str(row[8]),
                    keywords=tuple(raw_keywords),
                    provenance_statement=str(row[10]),
                    measurement_unit_text=str(row[11]),
                    measurement_unit_code=str(row[12]),
                    sensor_id_min=int(row[13]),
                    sensor_id_max=int(row[14]),
                    radiation_min_msvh=float(row[15]),
                    radiation_max_msvh=float(row[16]),
                    query_row_limit=int(row[17]),
                    date_published=row[18] if row[18] is not None else None,
                    unit_uri=str(row[19]) if row[19] is not None else None,
                    source_dataset_doi=str(row[20]) if row[20] is not None else None,
                )
                fair_profiles[profile.dataset_profile_code] = profile

    snapshot = KnowledgeBaseSnapshot(
        guardrails=guardrails,
        resonances=resonances,
        i18n_templates=i18n_templates,
        default_templates=default_templates,
        fair_profiles=fair_profiles,
    )

    if not snapshot.is_ready():
        raise RuntimeError(
            "Fallo critico de arranque (Fail-Closed): la Base de Conocimiento en "
            "PostgreSQL 18 no contiene guardarrailes o polos de resonancia activos."
        )

    logger.info(
        "Base de Conocimiento hidratada en RAM: guardrails=%d resonances=%d langs=%d fair_profiles=%d",
        len(guardrails),
        len(resonances),
        len(i18n_templates),
        len(fair_profiles),
    )
    return snapshot