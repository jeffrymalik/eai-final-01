# Aplikasi B — Dapur Kantin
# Build context = root repo (lihat compose.yaml), supaya bisa menyalin contracts/.
FROM python:3.12.16-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /srv

COPY app-b/requirements.txt .
RUN pip install --root-user-action=ignore -r requirements.txt

COPY app-b/app ./app

# Generate stub gRPC dari kontrak (sumber kebenaran: contracts/kantin.proto).
# -Iapp/pb=... membuat import hasil generate berbentuk `from app.pb import kantin_pb2`.
COPY contracts/kantin.proto /contracts/kantin.proto
RUN mkdir -p app/pb && touch app/pb/__init__.py \
    && python -m grpc_tools.protoc -Iapp/pb=/contracts \
       --python_out=. --grpc_python_out=. /contracts/kantin.proto

# User non-root; /data (volume SQLite) dimiliki user ini
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin appuser \
    && mkdir -p /data && chown appuser:appuser /data
USER appuser

EXPOSE 8002 50051
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8002"]
