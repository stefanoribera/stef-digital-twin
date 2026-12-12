-- =============================================================================
-- STEF-TWIN: 00_CORE_TELEMETRY_AND_I18N (ESTADO SOBERANO, TELEMETRIA E I18N)
-- =============================================================================
-- Motor: PostgreSQL 18
-- Cumplimiento Normativo: EOSC-Synergy D3.1 (Calidad) y D3.3 (FAIR JSON-LD)
-- Descripcion Arquitectonica:
--   1. Aisla los espacios de nombres logicos (core, physics) manteniendo
--      compatibilidad binaria 100% con public.telemetry (58 MB en backup.dump).
--   2. Repara en caliente la ausencia del indice compuesto cubriente sobre
--      public.telemetry para garantizar lecturas Index-Only Scan en O(log N)
--      y neutralizar vectores de amplificacion de I/O no autenticados.
--   3. Implementa el patron institucional SAP T100 (codigos canonicos +
--      plantillas localizadas) con integridad referencial ON DELETE RESTRICT.
--   4. Externaliza los metadatos FAIRsFAIR (FsF-F1, FsF-F2, FsF-R1.1, FsF-R1.2)
--      y los limites fisicos de la matriz de sensores fuera del codigo Python
--      para cumplir estrictamente la invariante de Cero Numeros Magicos.
-- =============================================================================

-- 1. AISLAMIENTO DE ESQUEMAS SOBERANOS
-- -----------------------------------------------------------------------------
CREATE SCHEMA IF NOT EXISTS core;
COMMENT ON SCHEMA core IS 'Catalogos maestros de localizacion T100 y perfiles de metadatos FAIR EOSC D3.3.';

CREATE SCHEMA IF NOT EXISTS physics;
COMMENT ON SCHEMA physics IS 'Base de conocimiento determinista para limites cinematicos LHC/CMS y resonancias.';

-- 2. PARIDAD BINARIA Y OPTIMIZACION DE TELEMETRIA (COMPATIBLE CON BACKUP.DUMP)
-- -----------------------------------------------------------------------------
-- Se preserva public.telemetry con los tipos exactos del volcado binario
-- (INTEGER, TIMESTAMP WITHOUT TIME ZONE, DOUBLE PRECISION) para no invalidar
-- pg_restore ni reescribir los 58 MB existentes en el volumen persistente.
CREATE SEQUENCE IF NOT EXISTS public.telemetry_id_seq
    AS INTEGER
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE TABLE IF NOT EXISTS public.telemetry (
    id INTEGER NOT NULL DEFAULT nextval('public.telemetry_id_seq'::regclass),
    "timestamp" TIMESTAMP WITHOUT TIME ZONE NOT NULL,
    sensor_id INTEGER NOT NULL,
    radiation_level DOUBLE PRECISION NOT NULL,
    CONSTRAINT telemetry_pkey PRIMARY KEY (id)
);
COMMENT ON TABLE public.telemetry IS 'Serie temporal de niveles de radiacion sincrotron (mSv/h) por sensor.';
COMMENT ON COLUMN public.telemetry.sensor_id IS 'Identificador fisico del sensor en el anillo detector [1..100].';
COMMENT ON COLUMN public.telemetry.radiation_level IS 'Tasa de dosis equivalente ambiental medida en mSv/h.';

ALTER SEQUENCE public.telemetry_id_seq OWNED BY public.telemetry.id;

CREATE INDEX IF NOT EXISTS idx_telemetry_time
    ON public.telemetry ("timestamp");
COMMENT ON INDEX public.idx_telemetry_time IS 'Indice B-tree base sobre marca temporal preservado por paridad con backup.dump.';

-- Remediacion critica de rendimiento: INCLUDE (radiation_level) deposita la
-- carga util en las hojas del arbol B sin inflar los nodos interiores,
-- habilitando Index-Only Scans puros (cero lecturas aleatorias al heap de 58 MB)
-- para el endpoint GET /telemetry/{sensor_id}.
CREATE INDEX IF NOT EXISTS idx_telemetry_sensor_time
    ON public.telemetry (sensor_id, "timestamp" DESC)
    INCLUDE (radiation_level);
COMMENT ON INDEX public.idx_telemetry_sensor_time IS 'Indice B-tree compuesto cubriente para consultas O(log N) Index-Only Scan por sensor.';

-- 3. ARQUITECTURA DE CLASES DE MENSAJE T100 (LOCALIZACION DIRIGIDA POR BACKEND)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS core.languages (
    language_id SMALLINT GENERATED ALWAYS AS IDENTITY,
    language_iso_code CHAR(2) NOT NULL,
    language_name VARCHAR(80) NOT NULL,
    language_native_name VARCHAR(80) NOT NULL,
    is_language_active BOOLEAN NOT NULL DEFAULT TRUE,
    record_created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_core_languages PRIMARY KEY (language_id),
    CONSTRAINT uq_core_languages_iso_code UNIQUE (language_iso_code)
);
COMMENT ON TABLE core.languages IS 'Catalogo ISO 639-1 de idiomas soportados para resolucion determinista de mensajes.';

CREATE INDEX IF NOT EXISTS idx_core_languages_active
    ON core.languages (is_language_active)
    WHERE is_language_active = TRUE;
COMMENT ON INDEX core.idx_core_languages_active IS 'Indice parcial para filtrado rapido de idiomas activos en memoria.';

CREATE TABLE IF NOT EXISTS core.severity_levels (
    severity_level_id SMALLINT GENERATED ALWAYS AS IDENTITY,
    severity_level_code SMALLINT NOT NULL,
    severity_level_name VARCHAR(40) NOT NULL,
    severity_level_description TEXT NOT NULL,
    CONSTRAINT pk_core_severity_levels PRIMARY KEY (severity_level_id),
    CONSTRAINT uq_core_severity_levels_code UNIQUE (severity_level_code),
    CONSTRAINT uq_core_severity_levels_name UNIQUE (severity_level_name),
    CONSTRAINT chk_core_severity_levels_range CHECK (severity_level_code BETWEEN 1 AND 5)
);
COMMENT ON TABLE core.severity_levels IS 'Niveles de severidad operativa para decisiones del motor de inferencia y auditoria.';

CREATE TABLE IF NOT EXISTS core.system_response_codes (
    system_response_code_id INTEGER GENERATED ALWAYS AS IDENTITY,
    severity_level_id SMALLINT NOT NULL,
    system_response_code_value VARCHAR(80) NOT NULL,
    system_response_default_template TEXT NOT NULL,
    record_created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_core_sys_response_codes PRIMARY KEY (system_response_code_id),
    CONSTRAINT uq_core_sys_response_code_val UNIQUE (system_response_code_value),
    CONSTRAINT fk_core_sys_resp_severity FOREIGN KEY (severity_level_id)
        REFERENCES core.severity_levels (severity_level_id) ON DELETE RESTRICT
);
COMMENT ON TABLE core.system_response_codes IS 'Patron SAP T100: codigos canonicos inmutables emitidos por PhysicsOracle y la API.';

CREATE INDEX IF NOT EXISTS idx_core_sys_resp_severity_id
    ON core.system_response_codes (severity_level_id);
COMMENT ON INDEX core.idx_core_sys_resp_severity_id IS 'Optimiza JOINs de auditoria por nivel de severidad.';

CREATE TABLE IF NOT EXISTS core.system_response_translations (
    system_response_translation_id INTEGER GENERATED ALWAYS AS IDENTITY,
    system_response_code_id INTEGER NOT NULL,
    language_id SMALLINT NOT NULL,
    system_response_translation_template TEXT NOT NULL,
    CONSTRAINT pk_core_sys_response_translations PRIMARY KEY (system_response_translation_id),
    CONSTRAINT uq_core_sys_resp_trans_pair UNIQUE (system_response_code_id, language_id),
    CONSTRAINT fk_core_sys_resp_trans_code FOREIGN KEY (system_response_code_id)
        REFERENCES core.system_response_codes (system_response_code_id) ON DELETE RESTRICT,
    CONSTRAINT fk_core_sys_resp_trans_lang FOREIGN KEY (language_id)
        REFERENCES core.languages (language_id) ON DELETE RESTRICT
);
COMMENT ON TABLE core.system_response_translations IS 'Plantillas localizadas (es/en) con interpolacion segura de parametros fisicos.';

CREATE INDEX IF NOT EXISTS idx_core_sys_resp_trans_code_id
    ON core.system_response_translations (system_response_code_id);
COMMENT ON INDEX core.idx_core_sys_resp_trans_code_id IS 'Optimiza la resolucion de plantillas desde el codigo canonico.';

CREATE INDEX IF NOT EXISTS idx_core_sys_resp_trans_lang_id
    ON core.system_response_translations (language_id);
COMMENT ON INDEX core.idx_core_sys_resp_trans_lang_id IS 'Optimiza la carga masiva en cache RAM por idioma activo durante el arranque ASGI.';

-- 4. REGISTRO DE METADATOS FAIR Y FRONTERAS DE SENSORES (EOSC-SYNERGY D3.3)
-- -----------------------------------------------------------------------------
-- Satisface las metricas programaticas FAIRsFAIR (Tabla 3 de EOSC D3.3):
--   FsF-F1-01D / FsF-F1-02D: Prefijo URI persistente y globalmente unico.
--   FsF-F2-01M: Elementos descriptivos nucleares (creator, publisher, keywords).
--   FsF-I1-01M: Contexto formal de representacion de conocimiento (JSON-LD).
--   FsF-R1.1-01M: Licencia legible por maquina (SPDX / Creative Commons URI).
--   FsF-R1.2-01M: Trazabilidad y procedencia instrumental del flujo de datos.
CREATE TABLE IF NOT EXISTS core.fair_dataset_profiles (
    fair_dataset_profile_id SMALLINT GENERATED ALWAYS AS IDENTITY,
    dataset_profile_code VARCHAR(60) NOT NULL,
    jsonld_context_url VARCHAR(255) NOT NULL,
    jsonld_dataset_type VARCHAR(80) NOT NULL,
    persistent_id_uri_template VARCHAR(255) NOT NULL,
    dataset_title_template VARCHAR(255) NOT NULL,
    dataset_description TEXT NOT NULL,
    license_url VARCHAR(255) NOT NULL,
    creator_name VARCHAR(150) NOT NULL,
    publisher_name VARCHAR(150) NOT NULL,
    keywords_csv TEXT NOT NULL,
    provenance_statement TEXT NOT NULL,
    measurement_unit_text VARCHAR(32) NOT NULL,
    measurement_unit_code VARCHAR(32) NOT NULL,
    date_published DATE,
    unit_uri VARCHAR(255),
    source_dataset_doi VARCHAR(255),
    sensor_id_min INTEGER NOT NULL,
    sensor_id_max INTEGER NOT NULL,
    radiation_min_msvh DOUBLE PRECISION NOT NULL,
    radiation_max_msvh DOUBLE PRECISION NOT NULL,
    query_row_limit INTEGER NOT NULL,
    is_profile_active BOOLEAN NOT NULL DEFAULT TRUE,
    record_created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT pk_core_fair_dataset_profiles PRIMARY KEY (fair_dataset_profile_id),
    CONSTRAINT uq_core_fair_dataset_profile_code UNIQUE (dataset_profile_code),
    CONSTRAINT chk_core_fair_sensor_bounds CHECK (sensor_id_min > 0 AND sensor_id_min <= sensor_id_max),
    CONSTRAINT chk_core_fair_radiation_bounds CHECK (radiation_min_msvh >= 0.0 AND radiation_min_msvh < radiation_max_msvh),
    CONSTRAINT chk_core_fair_query_limit CHECK (query_row_limit BETWEEN 1 AND 1000)
);
ALTER TABLE core.fair_dataset_profiles ADD COLUMN IF NOT EXISTS date_published DATE;
ALTER TABLE core.fair_dataset_profiles ADD COLUMN IF NOT EXISTS unit_uri VARCHAR(255);
ALTER TABLE core.fair_dataset_profiles ADD COLUMN IF NOT EXISTS source_dataset_doi VARCHAR(255);
COMMENT ON TABLE core.fair_dataset_profiles IS 'Parametros dinamicos de interoperabilidad FAIR JSON-LD (EOSC D3.3) y cotas fisicas de sensores.';
COMMENT ON COLUMN core.fair_dataset_profiles.persistent_id_uri_template IS 'Plantilla URI resoluble para garantizar identificadores globalmente unicos (FsF-F1).';
COMMENT ON COLUMN core.fair_dataset_profiles.license_url IS 'URI de licencia abierta legible por evaluadores automaticos como F-UJI (FsF-R1.1).';
COMMENT ON COLUMN core.fair_dataset_profiles.date_published IS 'Fecha de publicacion del conjunto de datos para cumplimiento FsF-F2-01M.';
COMMENT ON COLUMN core.fair_dataset_profiles.unit_uri IS 'URI semantica QUDT/UCUM de la unidad medida para cumplimiento FsF-I1-02M.';
COMMENT ON COLUMN core.fair_dataset_profiles.source_dataset_doi IS 'DOI de procedencia origen (CERN CMS Open Data) para relacion isBasedOn FsF-I3-01M.';