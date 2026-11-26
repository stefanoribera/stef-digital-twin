"""Motor de inferencia determinista Forward-Chaining (PhysicsOracle).

Arquitectura Bipartita:
    Evalua hechos cinematicos crudos (Tier-0 y Tier-2) y masas invariantes
    reconstruidas (Tier-2) contra la instantanea inmutable KnowledgeBaseSnapshot
    hidratada desde PostgreSQL 18, operando estrictamente en O(1) RAM sin
    consultas SQL en la ruta critica.
"""

import logging
import math
from typing import Any

from stef_twin.engine.knowledge_base import (
    FairDatasetProfile,
    KinematicGuardrail,
    KnowledgeBaseSnapshot,
    ParticleResonance,
)
from stef_twin.engine.schemas import CollisionPayload

logger = logging.getLogger(__name__)


class PhysicsOracle:
    """Sistema experto determinista para cinematica LHC/CMS y resonancias PDG."""

    def __init__(self, snapshot: KnowledgeBaseSnapshot, default_language_iso: str = "es") -> None:
        self._snapshot = snapshot
        self._default_language_iso = str(default_language_iso).strip().lower()

    @property
    def snapshot(self) -> KnowledgeBaseSnapshot:
        """Expone la instantanea activa de solo lectura."""
        return self._snapshot

    def update_snapshot(self, snapshot: KnowledgeBaseSnapshot) -> None:
        """Reemplaza atomicamente la instantanea en RAM tras recarga en caliente."""
        if not snapshot.is_ready():
            raise RuntimeError("Fallo de recarga (Fail-Closed): la nueva instantanea carece de reglas activas.")
        self._snapshot = snapshot
        logger.info("Instantanea de PhysicsOracle actualizada atomicamente en RAM.")

    def _require_guardrail(self, guardrail_code: str) -> KinematicGuardrail:
        """Recupera un guardarrail obligatorio o aborta en modo Fail-Closed."""
        rule = self._snapshot.guardrails.get(guardrail_code)
        if rule is None:
            raise RuntimeError(f"Fallo critico (Fail-Closed): guardarrail ausente en RAM: {guardrail_code}")
        return rule

    def _require_resonance(self, particle_code: str) -> ParticleResonance:
        """Recupera un polo de resonancia obligatorio o aborta en modo Fail-Closed."""
        pole = self._snapshot.resonances.get(particle_code)
        if pole is None:
            raise RuntimeError(f"Fallo critico (Fail-Closed): polo de resonancia ausente en RAM: {particle_code}")
        return pole

    def _require_fair_profile(self, profile_code: str) -> FairDatasetProfile:
        """Recupera un perfil FAIR obligatorio o aborta en modo Fail-Closed."""
        profile = self._snapshot.fair_profiles.get(profile_code)
        if profile is None:
            raise RuntimeError(f"Fallo critico (Fail-Closed): perfil FAIR ausente en RAM: {profile_code}")
        return profile

    @staticmethod
    def _violates_bounds(value: float, rule: KinematicGuardrail) -> bool:
        """Evalua si un escalar viola el intervalo abierto o cerrado de la regla."""
        val = float(value)
        below_min = val < rule.min_value if rule.is_min_inclusive else val <= rule.min_value
        above_max = val > rule.max_value if rule.is_max_inclusive else val >= rule.max_value
        return bool(below_min or above_max)

    def evaluate_kinematics(self, payload: CollisionPayload, language_iso: str | None = None) -> dict[str, Any]:
        """Evalua momento transverso, pseudorapidez y angulo azimutal contra el LHC/CMS."""
        lang = str(language_iso or self._default_language_iso).strip().lower()
        pt_rule = self._require_guardrail("LHC_MAX_SINGLE_PARTICLE_PT_GEV")
        eta_rule = self._require_guardrail("CMS_MUON_ACCEPTANCE_ETA")
        phi_rule = self._require_guardrail("AZIMUTHAL_ANGLE_PHI_RAD")

        # Regla 1: Conservacion de energia y limite de haz LHC Run-3 (0 < pT <= 6800 GeV)
        for pt_val in (float(payload.pt1), float(payload.pt2)):
            if self._violates_bounds(pt_val, pt_rule):
                params = {"actual": pt_val, "min_val": pt_rule.min_value, "max_val": pt_rule.max_value}
                reason = self._snapshot.resolve_message(pt_rule.violation_code, params, lang)
                return {
                    "status": "HARD_STOP",
                    "code": pt_rule.violation_code,
                    "classification": "REJECTED",
                    "reason": reason,
                    "params": params,
                }

        # Regla 2: Aceptancia geometrica fiducial del detector de muones CMS (|eta| <= 2.4)
        for eta_val in (float(payload.eta1), float(payload.eta2)):
            if self._violates_bounds(eta_val, eta_rule):
                params = {"actual": abs(eta_val), "min_val": eta_rule.min_value, "max_val": eta_rule.max_value}
                reason = self._snapshot.resolve_message(eta_rule.violation_code, params, lang)
                return {
                    "status": "HARD_STOP",
                    "code": eta_rule.violation_code,
                    "classification": "REJECTED",
                    "reason": reason,
                    "params": params,
                }

        # Regla 3: Dominio ciclico azimutal exacto [-pi, pi]
        for phi_val in (float(payload.phi1), float(payload.phi2)):
            if self._violates_bounds(phi_val, phi_rule):
                params = {"actual": phi_val, "min_val": phi_rule.min_value, "max_val": phi_rule.max_value}
                reason = self._snapshot.resolve_message(phi_rule.violation_code, params, lang)
                return {
                    "status": "HARD_STOP",
                    "code": phi_rule.violation_code,
                    "classification": "REJECTED",
                    "reason": reason,
                    "params": params,
                }

        pass_reason = self._snapshot.resolve_message("OPT_KINEMATICS_PASS", {}, lang)
        return {
            "status": "PASS",
            "code": "OPT_KINEMATICS_PASS",
            "classification": "VALID_KINEMATICS",
            "reason": pass_reason,
            "params": {},
        }

    def evaluate_resonance(self, invariant_mass: float, particle_code: str = "Z_BOSON", language_iso: str | None = None) -> dict[str, Any]:
        """Clasifica la masa invariante relativista contra el polo PDG activo."""
        lang = str(language_iso or self._default_language_iso).strip().lower()
        mass = float(invariant_mass)
        if not math.isfinite(mass) or mass < 0.0:
            raise ValueError(f"Masa invariante no fisica o no finita recibida: {invariant_mass!r}")

        pole = self._require_resonance(particle_code)
        params = {
            "invariant_mass": mass,
            "rest_mass": pole.rest_mass_gev,
            "tolerance": pole.mass_tolerance_gev,
        }

        if abs(mass - pole.rest_mass_gev) <= pole.mass_tolerance_gev:
            narrative = self._snapshot.resolve_message(pole.match_code, params, lang)
            return {
                "status": "OPTIMAL",
                "code": pole.match_code,
                "classification": pole.classification_label,
                "resonance_id": int(pole.resonance_id),
                "narrative": narrative,
            }

        bg_narrative = self._snapshot.resolve_message(pole.background_code, params, lang)
        return {
            "status": "IGNORED",
            "code": pole.background_code,
            "classification": "BACKGROUND",
            "resonance_id": None,
            "narrative": bg_narrative,
        }

    def validate_sensor_id(self, sensor_id: int, profile_code: str = "SYNCHROTRON_RADIATION_TELEMETRY") -> bool:
        """Verifica dinamicamente si sensor_id pertenece al anillo detector configurado en BD."""
        profile = self._require_fair_profile(profile_code)
        sid = int(sensor_id)
        return bool(profile.sensor_id_min <= sid <= profile.sensor_id_max)