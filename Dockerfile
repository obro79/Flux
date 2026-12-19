FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_SYSTEM_PYTHON=1

WORKDIR /app

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        build-essential \
        ca-certificates \
        curl \
        libpq-dev \
    && rm -rf /var/lib/apt/lists/* \
    && pip install --no-cache-dir uv \
    && useradd --system --create-home --user-group flux

COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev

COPY services ./services
COPY scripts ./scripts
# The offline report loads recorded results and the built-in CSV exercise.
COPY docs/results/*.json ./docs/results/
COPY examples/trades.csv ./examples/
COPY examples/check/trades.csv examples/check/reference.csv ./examples/check/

ENV PATH="/app/.venv/bin:${PATH}"

USER flux

CMD ["uvicorn", "services.api.main:app", "--host", "0.0.0.0", "--port", "8000"]
