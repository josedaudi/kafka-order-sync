FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

# Install build essentials only if needed for wheels, keep image lean
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml .
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir ".[dev]"

COPY config/ config/
COPY producer/ producer/
COPY partner_api/ partner_api/
COPY consumer/ consumer/
COPY tests/ tests/

CMD ["python", "-m", "consumer.worker"]
