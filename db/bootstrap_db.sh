#!/usr/bin/env sh
# =============================================================================
# STEF-TWIN: ORQUESTADOR DETERMINISTA DE ESTADO SOBERANO (POSTGRESQL 18)
# =============================================================================
# Proposito Arquitectonico:
#   Unifica el arranque en frio (/docker-entrypoint-initdb.d/) y las migraciones
#   en caliente (invocadas desde deploy.sh) bajo una secuencia causal estricta:
#     Fase 1: Sondeo O(1) de ocupacion en public.telemetry (LIMIT 1). Si el
#             volumen esta vacio y existe backup.dump, ejecuta pg_restore antes
#             del DDL para que los nuevos indices cubrientes no sean eliminados
#             por la directiva --clean del volcado binario.
#     Fase 2: Ejecucion lexica determinista de db/ddl/*.sql con ON_ERROR_STOP=1.
#     Fase 3: Hidratacion idempotente de db/dml/*.sql (T100, guardarrailes LHC,
#             resonancias PDG y perfiles FAIR JSON-LD EOSC-Synergy D3.3).
# Nota de Ingenieria de Sistemas:
#   No se invoca 'exit 0' al finalizar porque el entrypoint oficial de la imagen
#   postgres:18 ejecuta '. "$f"' (source) cuando el archivo tiene permisos 0644;
#   un 'exit 0' abortaria el proceso padre antes de abrir el socket TCP 5432.
# =============================================================================

set -eu

: "${POSTGRES_USER:?Variable obligatoria POSTGRES_USER no definida}"
: "${POSTGRES_DB:?Variable obligatoria POSTGRES_DB no definida}"

DB_DDL_DIR="${DB_DDL_DIR:-/opt/db/ddl}"
DB_DML_DIR="${DB_DML_DIR:-/opt/db/dml}"
DB_DUMP_FILE="${DB_DUMP_FILE:-/opt/backup/backup.dump}"

echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DB-BOOTSTRAP] Verificando estado de public.telemetry en ${POSTGRES_DB}..."

# Sondeo O(1) en dos fases: PostgreSQL resuelve tablas en analisis sintactico antes de evaluar CASE
TELEMETRY_EXISTS="$(
    psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc \
    "SELECT CASE WHEN to_regclass('public.telemetry') IS NULL THEN 0 ELSE 1 END;"
)"

if [ "$TELEMETRY_EXISTS" = "1" ]; then
    TELEMETRY_HAS_ROWS="$(
        psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc \
        "SELECT COUNT(*) FROM (SELECT 1 FROM public.telemetry LIMIT 1) AS probe;"
    )"
else
    TELEMETRY_HAS_ROWS="0"
fi

if [ -d "$DB_DUMP_FILE" ]; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DB-BOOTSTRAP] ADVERTENCIA: ${DB_DUMP_FILE} es un directorio (montaje fantasma de Docker), no un archivo binario; se omite pg_restore."
fi

# Verifica archivo regular no vacio (-f && -s) para neutralizar directorios fantasma en clones limpios
if [ "$TELEMETRY_HAS_ROWS" = "0" ] && [ -f "$DB_DUMP_FILE" ] && [ -s "$DB_DUMP_FILE" ]; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DB-BOOTSTRAP] Tabla telemetry vacia o ausente. Restaurando archivo binario ${DB_DUMP_FILE}..."
    pg_restore \
        -U "$POSTGRES_USER" \
        -d "$POSTGRES_DB" \
        --clean \
        --if-exists \
        --no-owner \
        --no-privileges \
        "$DB_DUMP_FILE"
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DB-BOOTSTRAP] Restauracion binaria de telemetria completada."
else
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DB-BOOTSTRAP] Se omite pg_restore (ocupacion=${TELEMETRY_HAS_ROWS}, archivo_dump=${DB_DUMP_FILE})."
fi

echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DB-BOOTSTRAP] Aplicando contratos estructurales DDL desde ${DB_DDL_DIR}..."
for sql_file in "$DB_DDL_DIR"/*.sql; do
    [ -f "$sql_file" ] || continue
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DB-BOOTSTRAP] Ejecutando DDL: ${sql_file}"
    psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f "$sql_file"
done

echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DB-BOOTSTRAP] Hidratando semilla determinista DML desde ${DB_DML_DIR}..."
for sql_file in "$DB_DML_DIR"/*.sql; do
    [ -f "$sql_file" ] || continue
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DB-BOOTSTRAP] Ejecutando DML: ${sql_file}"
    psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f "$sql_file"
done

echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DB-BOOTSTRAP] Capa de estado soberano PostgreSQL 18 sincronizada."