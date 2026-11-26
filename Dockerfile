# ==============================================================================
# Stage 1: Component-Aware Builder
# ==============================================================================
FROM python:3.14-slim AS builder

COPY --from=ghcr.io/astral-sh/uv:0.12.10 /uv /uvx /bin/

ENV PYTHONUNBUFFERED=1 \
    UV_PROJECT_ENVIRONMENT="/opt/venv" \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libpq-dev \
    python3-dev && \
    rm -rf /var/lib/apt/lists/*

# Lista blanca estricta de componentes arquitectonicos (incluye perfil test para EOSC D3.1)
ARG COMPONENT
RUN case "$COMPONENT" in \
      api|compute|ui|test) ;; \
      *) echo "ERROR: COMPONENT debe ser api, compute, ui o test" && exit 1 ;; \
    esac

WORKDIR /app
COPY pyproject.toml uv.lock ./

# Capa 1 cacheable: compila dependencias externas sin invalidar cache al editar src/
RUN if [ "$COMPONENT" = "test" ]; then \
      uv sync --locked --no-install-project --all-extras --dev; \
    else \
      uv sync --locked --no-install-project --no-dev --extra "${COMPONENT}"; \
    fi

# Capa 2: registra metadatos PEP 621 y puntero editable hacia /app/src/stef_twin
COPY src/ ./src/
RUN if [ "$COMPONENT" = "test" ]; then \
      uv sync --locked --all-extras --dev; \
    else \
      uv sync --locked --no-dev --extra "${COMPONENT}"; \
    fi

# ==============================================================================
# Stage 2: Runtime (Production Lightweight Image)
# ==============================================================================
FROM python:3.14-slim

COPY --from=ghcr.io/astral-sh/uv:0.12.10 /uv /uvx /bin/

ENV PYTHONUNBUFFERED=1 \
    UV_PROJECT_ENVIRONMENT="/opt/venv" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH="/app/src" \
    PATH="/opt/venv/bin:$PATH"

RUN apt-get update && apt-get install -y --no-install-recommends \
    libpq5 && \
    rm -rf /var/lib/apt/lists/*

# Enforce EGI rootless execution standard
RUN useradd --create-home --uid 10001 --shell /usr/sbin/nologin appuser

# Directorio soberano unificado (/app) que elimina el split-brain contra volumenes Compose
WORKDIR /app
COPY --from=builder /opt/venv /opt/venv
COPY --chown=appuser:appuser . .

USER appuser

CMD ["tail", "-f", "/dev/null"]

