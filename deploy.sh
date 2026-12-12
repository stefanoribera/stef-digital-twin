#!/usr/bin/env bash
# Orquestador determinista de despliegue para las 5 capas atomicas de stef-twin (EOSC D3.1 [QC.Aud])
set -euo pipefail

if [ ! -s .env ]; then
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DEPLOY] ERROR CRITICO: archivo .env ausente o vacio (ver .env.example)."
    exit 1
fi

echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DEPLOY] Inicializando infraestructura Zero-Copy EOSC stef-twin v2.1.0..."
echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DEPLOY] Asegurando red puente aislada (stef_net)..."
docker network create stef_net 2>/dev/null || true

echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DEPLOY] Desplegando Tier-3 (PostgreSQL 18) y Tier-1 (Redis)..."
docker compose up -d stef-db stef-redis

echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DEPLOY] Sondeando socket TCP de PostgreSQL 18 mediante pg_isready..."
RETRIES=0
# Sondeo activo determinista leyendo credenciales ya inyectadas en el contenedor stef-db
until docker compose exec -T stef-db sh -c 'pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB"' > /dev/null 2>&1; do
    if [ $RETRIES -ge 30 ]; then
        echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DEPLOY] FALLO CRITICO: PostgreSQL 18 no respondio en 30 segundos."
        exit 1
    fi
    echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DEPLOY] Esperando disponibilidad de PostgreSQL 18 (intento $((RETRIES+1))/30)..."
    sleep 1
    RETRIES=$((RETRIES+1))
done

echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DEPLOY] Sincronizando esquemas DDL/DML e indices cubrientes en PostgreSQL 18..."
docker compose exec -T stef-db sh /opt/db/bootstrap_db.sh

echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DEPLOY] Compilando imagenes multi-etapa conscientes de componente (api, compute, ui)..."
docker compose build stef-api stef-worker stef-ui

echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DEPLOY] Desplegando y verificando salud de las 5 capas sobre stef_net..."
docker compose up -d --wait stef-db stef-redis stef-api stef-worker stef-ui

echo "[$(date '+%Y-%m-%d %H:%M:%S')] [DEPLOY] Infraestructura completa stef-twin v2.1.0 (Tiers 0-4) OPERATIVA."
