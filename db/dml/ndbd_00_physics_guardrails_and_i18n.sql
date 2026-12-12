-- =============================================================================
-- STEF-TWIN: NDBD_00_PHYSICS_GUARDRAILS_AND_I18N (SEMILLA MAESTRA DETERMINISTA)
-- =============================================================================
-- Motor: PostgreSQL 18
-- Esquemas Destino: core, physics, public
-- Cumplimiento Normativo: EOSC-Synergy D3.1 (Calidad) y D3.3 (FAIRsFAIR Metrics)
-- Descripcion Arquitectonica:
--   1. Hidrata de forma idempotente (ON CONFLICT DO UPDATE) los catalogos de
--      idiomas (es, en), niveles de severidad y codigos canonicos SAP T100.
--   2. Registra en PostgreSQL 18 todas las cotas fisicas del LHC Run-3 (6800 GeV),
--      la aceptancia fiducial del detector de muones CMS (|eta| <= 2.4), el
--      dominio azimutal exacto [-pi(), pi()] y el polo del Boson Z0 del PDG
--      (91.1876 +/- 5.0 GeV), eliminando el archivo estatico YAML.
--   3. Registra los perfiles de metadatos FAIR JSON-LD y cotas de matriz de
--      sensores [1..100] para cumplir Cero Numeros Magicos en Python.
--   4. Retroalimenta resonance_id en filas historicas de public.physics_events.
-- =============================================================================

SET search_path TO core, physics, public;

-- 1. IDIOMAS MAESTROS (ISO 639-1)
-- -----------------------------------------------------------------------------
INSERT INTO core.languages (
    language_iso_code,
    language_name,
    language_native_name,
    is_language_active
) VALUES
('es', 'Spanish', 'Español', TRUE),
('en', 'English', 'English', TRUE)
ON CONFLICT (language_iso_code) DO UPDATE SET
    language_name = EXCLUDED.language_name,
    language_native_name = EXCLUDED.language_native_name,
    is_language_active = EXCLUDED.is_language_active;

-- 2. NIVELES DE SEVERIDAD OPERATIVA
-- -----------------------------------------------------------------------------
INSERT INTO core.severity_levels (
    severity_level_code,
    severity_level_name,
    severity_level_description
) VALUES
(1, 'INFO', 'Estado nominal del detector y deteccion confirmada de candidatos resonantes.'),
(2, 'WARNING', 'Ruido de fondo continuo del Modelo Estandar o recurso telemetrico sin lecturas.'),
(3, 'CRITICAL', 'Violacion cinematica/geometrica (HARD_STOP) o saturacion de cola de ingesta.')
ON CONFLICT (severity_level_code) DO UPDATE SET
    severity_level_name = EXCLUDED.severity_level_name,
    severity_level_description = EXCLUDED.severity_level_description;

-- 3. CATALOGO CANONICO DE CODIGOS DE RESPUESTA (PATRON SAP T100)
-- -----------------------------------------------------------------------------
INSERT INTO core.system_response_codes (
    severity_level_id,
    system_response_code_value,
    system_response_default_template
) VALUES
(
    (SELECT severity_level_id FROM core.severity_levels WHERE severity_level_code = 3),
    'ERR_KINEMATIC_PT_EXCEEDED',
    'Kinematic Violation: Transverse momentum ({actual:.2f} GeV) exceeds theoretical maximum ({max_val:.1f} GeV). Sensor calibration failure inferred.'
),
(
    (SELECT severity_level_id FROM core.severity_levels WHERE severity_level_code = 3),
    'ERR_KINEMATIC_PT_NON_POSITIVE',
    'Kinematic Violation: Transverse momentum ({actual:.4f} GeV) outside detector ADC domain ({min_val:.1f}, {max_val:.1f}] GeV.'
),
(
    (SELECT severity_level_id FROM core.severity_levels WHERE severity_level_code = 3),
    'ERR_GEOMETRIC_ETA_EXCEEDED',
    'Geometric Violation: Particle trajectory (|eta| = {actual:.2f}) exceeds CMS detector acceptance bounds (|eta| <= {max_val:.1f}).'
),
(
    (SELECT severity_level_id FROM core.severity_levels WHERE severity_level_code = 3),
    'ERR_AZIMUTHAL_PHI_OUT_OF_BOUNDS',
    'Geometric Violation: Azimuthal angle phi ({actual:.4f} rad) outside cyclic domain [{min_val:.4f}, {max_val:.4f}].'
),
(
    (SELECT severity_level_id FROM core.severity_levels WHERE severity_level_code = 1),
    'OPT_KINEMATICS_PASS',
    'Kinematic and geometric envelopes verified within LHC Run-3 and CMS acceptance limits.'
),
(
    (SELECT severity_level_id FROM core.severity_levels WHERE severity_level_code = 1),
    'OPT_Z_BOSON_RESONANCE',
    'Resonance detected at {invariant_mass:.2f} GeV (pole {rest_mass:.4f} +/- {tolerance:.2f} GeV). Consistent with leptonic decay of a Z-Boson.'
),
(
    (SELECT severity_level_id FROM core.severity_levels WHERE severity_level_code = 2),
    'INFO_STANDARD_MODEL_BACKGROUND',
    'Continuum event at {invariant_mass:.2f} GeV classified as Standard Model Drell-Yan background noise.'
),
(
    (SELECT severity_level_id FROM core.severity_levels WHERE severity_level_code = 3),
    'ERR_QUEUE_SATURATED',
    'Ingestion queue saturated ({max_depth} events). Retry later.'
),
(
    (SELECT severity_level_id FROM core.severity_levels WHERE severity_level_code = 2),
    'ERR_SENSOR_NOT_FOUND',
    'Sensor data not found for sensor_id={sensor_id}.'
)
ON CONFLICT (system_response_code_value) DO UPDATE SET
    severity_level_id = EXCLUDED.severity_level_id,
    system_response_default_template = EXCLUDED.system_response_default_template;

-- 4. PLANTILLAS LOCALIZADAS T100 (ESPANOL E INGLES)
-- -----------------------------------------------------------------------------
-- Las plantillas en espanol conservan el marcador canonico entre corchetes
-- ([Kinematic Violation] / [Geometric Violation]) para garantizar tanto la
-- legibilidad operativa en espanol como la invarianza de contratos black-box.
INSERT INTO core.system_response_translations (
    system_response_code_id,
    language_id,
    system_response_translation_template
) VALUES
-- Español (es)
(
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'ERR_KINEMATIC_PT_EXCEEDED'),
    (SELECT language_id FROM core.languages WHERE language_iso_code = 'es'),
    'Violación Cinemática [Kinematic Violation]: El momento transverso ({actual:.2f} GeV) excede el máximo teórico del LHC ({max_val:.1f} GeV). Se infiere fallo de calibración del sensor.'
),
(
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'ERR_KINEMATIC_PT_NON_POSITIVE'),
    (SELECT language_id FROM core.languages WHERE language_iso_code = 'es'),
    'Violación Cinemática [Kinematic Violation]: El momento transverso ({actual:.4f} GeV) está fuera del dominio del conversor ADC ({min_val:.1f}, {max_val:.1f}] GeV.'
),
(
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'ERR_GEOMETRIC_ETA_EXCEEDED'),
    (SELECT language_id FROM core.languages WHERE language_iso_code = 'es'),
    'Violación Geométrica [Geometric Violation]: La trayectoria de la partícula (|eta| = {actual:.2f}) excede la aceptancia fiducial del detector CMS (|eta| <= {max_val:.1f}).'
),
(
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'ERR_AZIMUTHAL_PHI_OUT_OF_BOUNDS'),
    (SELECT language_id FROM core.languages WHERE language_iso_code = 'es'),
    'Violación Geométrica [Geometric Violation]: El ángulo azimutal phi ({actual:.4f} rad) está fuera del dominio cíclico [{min_val:.4f}, {max_val:.4f}].'
),
(
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'OPT_KINEMATICS_PASS'),
    (SELECT language_id FROM core.languages WHERE language_iso_code = 'es'),
    'Envolvente cinemática y geométrica verificada dentro de los límites de LHC Run-3 y aceptancia CMS.'
),
(
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'OPT_Z_BOSON_RESONANCE'),
    (SELECT language_id FROM core.languages WHERE language_iso_code = 'es'),
    'Resonancia detectada en {invariant_mass:.2f} GeV (polo {rest_mass:.4f} +/- {tolerance:.2f} GeV). Consistente con desintegración leptónica de un Bosón Z.'
),
(
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'INFO_STANDARD_MODEL_BACKGROUND'),
    (SELECT language_id FROM core.languages WHERE language_iso_code = 'es'),
    'Evento continuo en {invariant_mass:.2f} GeV clasificado como ruido de fondo Drell-Yan del Modelo Estándar.'
),
(
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'ERR_QUEUE_SATURATED'),
    (SELECT language_id FROM core.languages WHERE language_iso_code = 'es'),
    'Cola de ingesta Redis saturada (tope {max_depth} eventos). Reintente más tarde.'
),
(
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'ERR_SENSOR_NOT_FOUND'),
    (SELECT language_id FROM core.languages WHERE language_iso_code = 'es'),
    'No se encontraron registros de telemetría para el sensor {sensor_id}.'
),
-- English (en)
(
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'ERR_KINEMATIC_PT_EXCEEDED'),
    (SELECT language_id FROM core.languages WHERE language_iso_code = 'en'),
    'Kinematic Violation: Transverse momentum ({actual:.2f} GeV) exceeds theoretical maximum ({max_val:.1f} GeV). Sensor calibration failure inferred.'
),
(
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'ERR_KINEMATIC_PT_NON_POSITIVE'),
    (SELECT language_id FROM core.languages WHERE language_iso_code = 'en'),
    'Kinematic Violation: Transverse momentum ({actual:.4f} GeV) outside detector ADC domain ({min_val:.1f}, {max_val:.1f}] GeV.'
),
(
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'ERR_GEOMETRIC_ETA_EXCEEDED'),
    (SELECT language_id FROM core.languages WHERE language_iso_code = 'en'),
    'Geometric Violation: Particle trajectory (|eta| = {actual:.2f}) exceeds CMS detector acceptance bounds (|eta| <= {max_val:.1f}).'
),
(
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'ERR_AZIMUTHAL_PHI_OUT_OF_BOUNDS'),
    (SELECT language_id FROM core.languages WHERE language_iso_code = 'en'),
    'Geometric Violation: Azimuthal angle phi ({actual:.4f} rad) outside cyclic domain [{min_val:.4f}, {max_val:.4f}].'
),
(
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'OPT_KINEMATICS_PASS'),
    (SELECT language_id FROM core.languages WHERE language_iso_code = 'en'),
    'Kinematic and geometric envelopes verified within LHC Run-3 and CMS acceptance limits.'
),
(
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'OPT_Z_BOSON_RESONANCE'),
    (SELECT language_id FROM core.languages WHERE language_iso_code = 'en'),
    'Resonance detected at {invariant_mass:.2f} GeV (pole {rest_mass:.4f} +/- {tolerance:.2f} GeV). Consistent with leptonic decay of a Z-Boson.'
),
(
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'INFO_STANDARD_MODEL_BACKGROUND'),
    (SELECT language_id FROM core.languages WHERE language_iso_code = 'en'),
    'Continuum event at {invariant_mass:.2f} GeV classified as Standard Model Drell-Yan background noise.'
),
(
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'ERR_QUEUE_SATURATED'),
    (SELECT language_id FROM core.languages WHERE language_iso_code = 'en'),
    'Ingestion queue saturated ({max_depth} events). Retry later.'
),
(
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'ERR_SENSOR_NOT_FOUND'),
    (SELECT language_id FROM core.languages WHERE language_iso_code = 'en'),
    'Sensor data not found for sensor_id={sensor_id}.'
)
ON CONFLICT (system_response_code_id, language_id) DO UPDATE SET
    system_response_translation_template = EXCLUDED.system_response_translation_template;

-- 5. GUARDARRAILES CINEMATICOS Y GEOMETRICOS (BASE DE CONOCIMIENTO FISICO)
-- -----------------------------------------------------------------------------
INSERT INTO physics.kinematic_guardrails (
    guardrail_code,
    min_value,
    max_value,
    is_min_inclusive,
    is_max_inclusive,
    unit_of_measure,
    violation_response_code_id,
    guardrail_description,
    is_guardrail_active
) VALUES
(
    'LHC_MAX_SINGLE_PARTICLE_PT_GEV',
    0.0,
    6800.0,
    FALSE,
    TRUE,
    'GeV/c',
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'ERR_KINEMATIC_PT_EXCEEDED'),
    'Limite fisico de energia por haz en LHC Run-3 (6.8 TeV). Todo pT > 6800 GeV viola la conservacion de energia.',
    TRUE
),
(
    'RAW_SENSOR_PT_CEILING_GEV',
    0.0,
    10000.0,
    FALSE,
    TRUE,
    'GeV/c',
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'ERR_KINEMATIC_PT_NON_POSITIVE'),
    'Cota sintactica superior de saturacion del conversor ADC antes de evaluar el firewall cinematico.',
    TRUE
),
(
    'CMS_MUON_ACCEPTANCE_ETA',
    -2.4,
    2.4,
    TRUE,
    TRUE,
    'adimensional',
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'ERR_GEOMETRIC_ETA_EXCEEDED'),
    'Aceptancia geometrica fiducial de las camaras de muones y trazador de silicio del detector CMS (|eta| <= 2.4).',
    TRUE
),
(
    'RAW_SENSOR_ETA_BOUNDS',
    -5.0,
    5.0,
    TRUE,
    TRUE,
    'adimensional',
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'ERR_GEOMETRIC_ETA_EXCEEDED'),
    'Cobertura calorimetrica frontal maxima del detector CMS (|eta| <= 5.0) en frontera sintactica.',
    TRUE
),
(
    'AZIMUTHAL_ANGLE_PHI_RAD',
    -pi(),
    pi(),
    TRUE,
    TRUE,
    'rad',
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'ERR_AZIMUTHAL_PHI_OUT_OF_BOUNDS'),
    'Dominio ciclico exacto IEEE-754 [-pi, pi] del angulo azimutal en el plano transverso al haz.',
    TRUE
)
ON CONFLICT (guardrail_code) DO UPDATE SET
    min_value = EXCLUDED.min_value,
    max_value = EXCLUDED.max_value,
    is_min_inclusive = EXCLUDED.is_min_inclusive,
    is_max_inclusive = EXCLUDED.is_max_inclusive,
    unit_of_measure = EXCLUDED.unit_of_measure,
    violation_response_code_id = EXCLUDED.violation_response_code_id,
    guardrail_description = EXCLUDED.guardrail_description,
    is_guardrail_active = EXCLUDED.is_guardrail_active;

-- 6. POLOS DE RESONANCIA DEL MODELO ESTANDAR
-- -----------------------------------------------------------------------------
INSERT INTO physics.particle_resonances (
    particle_code,
    particle_name,
    rest_mass_gev,
    mass_tolerance_gev,
    classification_label,
    match_response_code_id,
    background_response_code_id,
    is_resonance_active
) VALUES
(
    'Z_BOSON',
    'Boson Vectorial Neutro Z0',
    91.1876,
    5.0,
    'Z_BOSON_CANDIDATE',
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'OPT_Z_BOSON_RESONANCE'),
    (SELECT system_response_code_id FROM core.system_response_codes WHERE system_response_code_value = 'INFO_STANDARD_MODEL_BACKGROUND'),
    TRUE
)
ON CONFLICT (particle_code) DO UPDATE SET
    particle_name = EXCLUDED.particle_name,
    rest_mass_gev = EXCLUDED.rest_mass_gev,
    mass_tolerance_gev = EXCLUDED.mass_tolerance_gev,
    classification_label = EXCLUDED.classification_label,
    match_response_code_id = EXCLUDED.match_response_code_id,
    background_response_code_id = EXCLUDED.background_response_code_id,
    is_resonance_active = EXCLUDED.is_resonance_active;

-- 7. PERFILES DE INTEROPERABILIDAD FAIR (EOSC-SYNERGY D3.3 / FAIRSFAIR)
-- -----------------------------------------------------------------------------
INSERT INTO core.fair_dataset_profiles (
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
    date_published,
    unit_uri,
    source_dataset_doi,
    sensor_id_min,
    sensor_id_max,
    radiation_min_msvh,
    radiation_max_msvh,
    query_row_limit,
    is_profile_active
) VALUES
(
    'SYNCHROTRON_RADIATION_TELEMETRY',
    'https://schema.org',
    'Dataset',
    '/telemetry/{sensor_id}',
    'Synchrotron Radiation Telemetry - Sensor {sensor_id}',
    'Serie temporal de niveles de radiacion ambiental (mSv/h) registrada por el anillo de sensores del Gemelo Digital EOSC.',
    'https://creativecommons.org/licenses/by/4.0/',
    'Operation Digital Twin - Synchrotron Dosimetry Group',
    'IFCA / EOSC-Synergy Digital Twin Infrastructure',
    'EOSC,FAIR,JSON-LD,Synchrotron,Radiation,Telemetry,Dosimetry',
    'Adquisicion directa desde PostgreSQL 18 indexada temporalmente y validada bajo el marco EOSC-Synergy D3.3.',
    'mSv/h',
    'MSV_PER_HR',
    DATE '2026-11-18',
    'http://qudt.org/vocab/unit/MilliSV-PER-HR',
    NULL,
    1,
    100,
    0.0,
    1000000.0,
    10,
    TRUE
),
(
    'CMS_DIMUON_Z_BOSON_STREAM',
    'https://schema.org',
    'Dataset',
    '/physics/z-bosons',
    'CERN CMS Open Data - Reconstructed Z-Boson Dimuon Resonances',
    'Flujo columnar Zero-Copy Apache Arrow IPC de masas invariantes relativistas filtradas en la ventana del Boson Z0.',
    'https://creativecommons.org/publicdomain/zero/1.0/',
    'CERN CMS Collaboration / Operation Digital Twin Tier-2 Compute',
    'IFCA / EOSC-Synergy Digital Twin Infrastructure',
    'CERN,CMS,Dimuon,Z-Boson,Invariant Mass,Apache Arrow,ADBC',
    'Reconstruccion cinematica relativista vectorizada en Polars y validada por PhysicsOracle sobre PostgreSQL 18.',
    'GeV/c^2',
    'GEV',
    DATE '2026-11-18',
    'http://qudt.org/vocab/unit/GigaEV',
    'https://doi.org/10.7483/OPENDATA.CMS.XBN9.HFGT',
    1,
    100,
    0.0,
    1000000.0,
    1000,
    TRUE
)
ON CONFLICT (dataset_profile_code) DO UPDATE SET
    jsonld_context_url = EXCLUDED.jsonld_context_url,
    jsonld_dataset_type = EXCLUDED.jsonld_dataset_type,
    persistent_id_uri_template = EXCLUDED.persistent_id_uri_template,
    dataset_title_template = EXCLUDED.dataset_title_template,
    dataset_description = EXCLUDED.dataset_description,
    license_url = EXCLUDED.license_url,
    creator_name = EXCLUDED.creator_name,
    publisher_name = EXCLUDED.publisher_name,
    keywords_csv = EXCLUDED.keywords_csv,
    provenance_statement = EXCLUDED.provenance_statement,
    measurement_unit_text = EXCLUDED.measurement_unit_text,
    measurement_unit_code = EXCLUDED.measurement_unit_code,
    date_published = EXCLUDED.date_published,
    unit_uri = EXCLUDED.unit_uri,
    source_dataset_doi = EXCLUDED.source_dataset_doi,
    sensor_id_min = EXCLUDED.sensor_id_min,
    sensor_id_max = EXCLUDED.sensor_id_max,
    radiation_min_msvh = EXCLUDED.radiation_min_msvh,
    radiation_max_msvh = EXCLUDED.radiation_max_msvh,
    query_row_limit = EXCLUDED.query_row_limit,
    is_profile_active = EXCLUDED.is_profile_active;

-- 8. RETROALIMENTACION IDEMPOTENTE DE EVENTOS HISTORICOS (FASE 5/6)
-- -----------------------------------------------------------------------------
UPDATE public.physics_events
SET resonance_id = (
    SELECT resonance_id
    FROM physics.particle_resonances
    WHERE particle_code = 'Z_BOSON'
)
WHERE is_z_boson = TRUE
  AND resonance_id IS NULL;