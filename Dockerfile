FROM python:3.12.10-slim-bookworm
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PRISMA_BINARY_CACHE_DIR=/opt/prisma-cache PRISMA_NODEENV_CACHE_DIR=/opt/prisma-nodeenv
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends libatomic1 openssl ca-certificates && rm -rf /var/lib/apt/lists/*
COPY requirements-api.txt .
RUN pip install --no-cache-dir -r requirements-api.txt
COPY schema.prisma .
RUN DATABASE_URL=mysql://build:build@localhost:3306/build prisma generate --schema schema.prisma
COPY backend.py .
COPY service/ service/
COPY helpers/common.py helpers/__init__.py helpers/generate_monthly_charts.py helpers/generate_weekly_recommendations.py helpers/generate_user_weekly_recommendations.py helpers/ranking.py helpers/publication.py helpers/run_job.py helpers/retention.py helpers/
COPY scripts/ scripts/
COPY website/ website/
RUN python -m scripts.build_website
COPY migrations/ migrations/
RUN useradd --uid 10001 --create-home app && mkdir -p /outputs /opt/prisma-nodeenv && chown -R app:app /outputs /app /opt/prisma-cache /opt/prisma-nodeenv
USER app
EXPOSE 8000
CMD ["uvicorn", "backend:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1", "--no-access-log", "--proxy-headers", "--forwarded-allow-ips", "172.30.0.0/24"]
