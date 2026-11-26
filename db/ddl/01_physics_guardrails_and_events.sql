-- =============================================================================
-- STEF-TWIN: 01_PHYSICS_GUARDRAILS_AND_EVENTS (ORACULO FISICO Y EVENTOS CMS)
-- =============================================================================
-- Motor: PostgreSQL 18
-- Cumplimiento Normativo: EOSC-Synergy D3.1 (Madurez) y D3.3 (Zero-Copy Arrow)
-- Descripcion Arquitectonica y Fisica:
--   1. Reemplaza el archivo estatico YAML por dos catalogos relacionales en
--      3NF-5NF dentro del esquema physics:
--        a) physics.kinematic_guardrails: cotas de aceptancia geometrica del
--           detector CMS (|eta| <= 2.4), energia maxima por haz del LHC Run-3
--           (pT <= 6800 GeV) y envolventes sintacticas del sensor.
--        b) physics.particle_resonances: polos de masa invariante relativista
--           (ventana Breit-Wigner del Boson Z: 91.1876 +/- 5.0 GeV).
--   2. Vincula cada regla fisica al catalogo T100 (core.system_response_codes)
--      mediante llaves foraneas estrictas ON DELETE RESTRICT (cero CASCADE).
--   3. Evoluciona de forma no destructiva public.physics_events preservando
--      las tuplas existentes, anadiendo trazabilidad relacional (resonance_id)
--      y un indice parcial cubriente (WHERE is_z_boson = TRUE) con INCLUDE
--      (invariant_mass) para que el flujo binario ADBC -> Apache Arrow IPC
--      opere mediante Index-Only Scan sin escanear el ruido de fondo (97.5%).
-- =============================================================================

-- 1. GUARDARRAILES CINEMATICOS Y GEOMETRICOS (FIREWALL TIER-0 Y TIER-2)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS physics.kinematic_guardrails (
    guardrail_id SMALLINT GENERATED ALWAYS AS IDENTITY,
    guardrail_code VARCHAR(60) NOT NULL,
    min_value DOUBLE PRECISION NOT NULL,
    max_value DOUBLE PRECISION NOT NULL,
    is_min_inclusive BOOLEAN NOT NULL DEFAULT TRUE,
    is_max_inclusive BOOLEAN NOT NULL DEFAULT TRUE,
    unit_of_measure VARCHAR(24) NOT NULL,
    violation_response_code_id INTEGER NOT NULL,
    guardrail_description TEXT NOT NULL,
    is_guardrail_active BOOLEAN NOT NULL DEFAULT TRUE,
    record_created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_physics_kinematic_guardrails PRIMARY KEY (guardrail_id),
    CONSTRAINT uq_physics_kinematic_guardrails_code UNIQUE (guardrail_code),
    CONSTRAINT chk_physics_kinematic_bounds CHECK (min_value <= max_value),
    CONSTRAINT fk_physics_guardrails_resp_code FOREIGN KEY (violation_response_code_id)
        REFERENCES core.system_response_codes (system_response_code_id) ON DELETE RESTRICT
);
COMMENT ON TABLE physics.kinematic_guardrails IS 'Leyes cinematicas y limites de aceptancia del detector CMS cacheados en O(1) RAM por PhysicsOracle.';
COMMENT ON COLUMN physics.kinematic_guardrails.is_min_inclusive IS 'TRUE para cota cerrada [min, ...], FALSE para cota estricta abierta (min, ...] como pT > 0 GeV.';
COMMENT ON COLUMN physics.kinematic_guardrails.violation_response_code_id IS 'Codigo canonico T100 disparado cuando una particula viola la envolvente fisica.';

CREATE INDEX IF NOT EXISTS idx_physics_guardrails_active
    ON physics.kinematic_guardrails (is_guardrail_active)
    WHERE is_guardrail_active = TRUE;
COMMENT ON INDEX physics.idx_physics_guardrails_active IS 'Optimiza la hidratacion O(1) en RAM de reglas activas durante el arranque del contenedor.';

CREATE INDEX IF NOT EXISTS idx_physics_guardrails_resp_code
    ON physics.kinematic_guardrails (violation_response_code_id);
COMMENT ON INDEX physics.idx_physics_guardrails_resp_code IS 'Optimiza la verificacion referencial ON DELETE RESTRICT hacia core.system_response_codes.';

-- 2. POLOS DE RESONANCIA DE PARTICULAS FUNDAMENTALES (MODELO ESTANDAR)
-- -----------------------------------------------------------------------------
-- Formula relativista evaluada en Tier-2 sobre pares dimuonicos (m_mu << pT):
--   M = sqrt( 2 * pt1 * pt2 * (cosh(eta1 - eta2) - cos(phi1 - phi2)) )
-- Un evento se clasifica como candidato resonante cuando:
--   |M - rest_mass_gev| <= mass_tolerance_gev
CREATE TABLE IF NOT EXISTS physics.particle_resonances (
    resonance_id SMALLINT GENERATED ALWAYS AS IDENTITY,
    particle_code VARCHAR(40) NOT NULL,
    particle_name VARCHAR(80) NOT NULL,
    rest_mass_gev DOUBLE PRECISION NOT NULL,
    mass_tolerance_gev DOUBLE PRECISION NOT NULL,
    classification_label VARCHAR(60) NOT NULL,
    match_response_code_id INTEGER NOT NULL,
    background_response_code_id INTEGER NOT NULL,
    is_resonance_active BOOLEAN NOT NULL DEFAULT TRUE,
    record_created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_physics_particle_resonances PRIMARY KEY (resonance_id),
    CONSTRAINT uq_physics_particle_resonances_code UNIQUE (particle_code),
    CONSTRAINT chk_physics_resonance_positive_mass CHECK (
        rest_mass_gev > 0.0
        AND mass_tolerance_gev > 0.0
        AND mass_tolerance_gev < rest_mass_gev
    ),
    CONSTRAINT fk_physics_resonance_match_code FOREIGN KEY (match_response_code_id)
        REFERENCES core.system_response_codes (system_response_code_id) ON DELETE RESTRICT,
    CONSTRAINT fk_physics_resonance_bg_code FOREIGN KEY (background_response_code_id)
        REFERENCES core.system_response_codes (system_response_code_id) ON DELETE RESTRICT
);
COMMENT ON TABLE physics.particle_resonances IS 'Ventanas de masa invariante para clasificacion determinista de resonancias (ej. Boson Z a 91.1876 GeV).';
COMMENT ON COLUMN physics.particle_resonances.rest_mass_gev IS 'Masa en reposo certificada por el Particle Data Group (PDG) expresada en GeV/c^2.';
COMMENT ON COLUMN physics.particle_resonances.mass_tolerance_gev IS 'Semiancho de ventana experimental (+/- GeV) para aislamiento de candidatos.';

CREATE INDEX IF NOT EXISTS idx_physics_resonances_active
    ON physics.particle_resonances (is_resonance_active)
    WHERE is_resonance_active = TRUE;
COMMENT ON INDEX physics.idx_physics_resonances_active IS 'Optimiza la carga selectiva de polos de resonancia activos en PhysicsOracle.';

CREATE INDEX IF NOT EXISTS idx_physics_resonances_match_code
    ON physics.particle_resonances (match_response_code_id);
COMMENT ON INDEX physics.idx_physics_resonances_match_code IS 'Soporta integridad referencial ON DELETE RESTRICT para codigos de resonancia positiva.';

CREATE INDEX IF NOT EXISTS idx_physics_resonances_bg_code
    ON physics.particle_resonances (background_response_code_id);
COMMENT ON INDEX physics.idx_physics_resonances_bg_code IS 'Soporta integridad referencial ON DELETE RESTRICT para codigos de ruido de fondo Drell-Yan.';

-- 3. PERSISTENCIA TRANSACCIONAL DE COLISIONES Y EGRESO ZERO-COPY ARROW IPC
-- -----------------------------------------------------------------------------
CREATE SEQUENCE IF NOT EXISTS public.physics_events_id_seq
    AS INTEGER
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE TABLE IF NOT EXISTS public.physics_events (
    id INTEGER NOT NULL DEFAULT nextval('public.physics_events_id_seq'::regclass),
    pt1 DOUBLE PRECISION NOT NULL,
    eta1 DOUBLE PRECISION NOT NULL,
    phi1 DOUBLE PRECISION NOT NULL,
    pt2 DOUBLE PRECISION NOT NULL,
    eta2 DOUBLE PRECISION NOT NULL,
    phi2 DOUBLE PRECISION NOT NULL,
    invariant_mass DOUBLE PRECISION NOT NULL,
    is_z_boson BOOLEAN NOT NULL,
    narrative TEXT NOT NULL,
    processed_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT NOW(),
    resonance_id SMALLINT,
    CONSTRAINT physics_events_pkey PRIMARY KEY (id),
    CONSTRAINT chk_physics_events_kinematics CHECK (
        pt1 > 0.0
        AND pt2 > 0.0
        AND invariant_mass >= 0.0
    ),
    CONSTRAINT fk_physics_events_resonance FOREIGN KEY (resonance_id)
        REFERENCES physics.particle_resonances (resonance_id) ON DELETE RESTRICT
);
COMMENT ON TABLE public.physics_events IS 'Registro inmutable de colisiones dimuonicas reconstruidas por el pool asincrono Polars.';
COMMENT ON COLUMN public.physics_events.invariant_mass IS 'Masa invariante relativista reconstruida (GeV) transmitida sin copia via ADBC Arrow IPC.';
-- Evolucion no destructiva O(1) previa al comentario de catalogo para volumenes Fase 5/6
ALTER TABLE public.physics_events ADD COLUMN IF NOT EXISTS resonance_id SMALLINT;
COMMENT ON COLUMN public.physics_events.resonance_id IS 'Referencia opcional al polo resonante detectado (NULL para eventos de fondo continuo).';

ALTER SEQUENCE public.physics_events_id_seq OWNED BY public.physics_events.id;

-- Columna resonance_id garantizada antes de registrar restricciones e indices parciales

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'fk_physics_events_resonance'
          AND conrelid = 'public.physics_events'::regclass
    ) THEN
        ALTER TABLE public.physics_events
            ADD CONSTRAINT fk_physics_events_resonance
            FOREIGN KEY (resonance_id)
            REFERENCES physics.particle_resonances (resonance_id)
            ON DELETE RESTRICT;
    END IF;
END
$$;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'chk_physics_events_kinematics'
          AND conrelid = 'public.physics_events'::regclass
    ) THEN
        ALTER TABLE public.physics_events
            ADD CONSTRAINT chk_physics_events_kinematics
            CHECK (pt1 > 0.0 AND pt2 > 0.0 AND invariant_mass >= 0.0);
    END IF;
END
$$;

-- Indice parcial cubriente: indexa exclusivamente candidatos Z-Boson (~2.5%
-- del flujo CMS) e incrusta invariant_mass en las hojas B-tree para servir
-- SELECT invariant_mass FROM public.physics_events WHERE is_z_boson = TRUE
-- mediante Index-Only Scan directo hacia buffers C de Apache Arrow.
CREATE INDEX IF NOT EXISTS idx_physics_events_z_boson_mass
    ON public.physics_events (processed_at DESC)
    INCLUDE (invariant_mass)
    WHERE is_z_boson = TRUE;
COMMENT ON INDEX public.idx_physics_events_z_boson_mass IS 'Indice parcial cubriente para streaming Zero-Copy ADBC/Arrow IPC en O(log N) sin lecturas al heap.';

CREATE INDEX IF NOT EXISTS idx_physics_events_resonance_id
    ON public.physics_events (resonance_id)
    WHERE resonance_id IS NOT NULL;
COMMENT ON INDEX public.idx_physics_events_resonance_id IS 'Indice parcial para auditoria e integridad referencial de eventos resonantes.';