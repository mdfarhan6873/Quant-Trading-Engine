FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=Asia/Kolkata \
    DEBIAN_FRONTEND=noninteractive

WORKDIR /app

# Build deps for curl_cffi / py_vollib / lets-be-rational wheels if needed, plus tzdata & curl healthcheck
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    gcc \
    libffi-dev \
    curl \
    tzdata \
    && ln -snf /usr/share/zoneinfo/$TZ /etc/localtime && echo $TZ > /etc/timezone \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt ./
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

COPY api.py main.py upstox_auth.py check_redis.py ./
COPY core/ ./core/
COPY data_ingestion/ ./data_ingestion/
COPY execution_engine/ ./execution_engine/
COPY strategy_engine/ ./strategy_engine/
COPY scripts/ ./scripts/

RUN mkdir -p /app/data /app/logs

EXPOSE 8000

HEALTHCHECK --interval=15s --timeout=5s --start-period=15s --retries=4 \
  CMD curl -fsS http://127.0.0.1:8000/healthz || exit 1

# Single worker MUST be enforced because StrategyBrain + RiskManager background loops run inside lifespan
CMD ["uvicorn", "api:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1", "--proxy-headers", "--forwarded-allow-ips", "*", "--ws-ping-interval", "20", "--ws-ping-timeout", "20"]
