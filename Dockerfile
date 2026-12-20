ARG BASE_IMAGE=python:3.12-slim
FROM ${BASE_IMAGE} AS builder

RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc libc6-dev \
    && rm -rf /var/lib/apt/lists/*
RUN python -m venv /opt/venv
COPY requirements.txt /tmp/requirements.txt
ARG PIP_INDEX_URL=https://pypi.org/simple
RUN /opt/venv/bin/pip install --no-cache-dir --index-url ${PIP_INDEX_URL} -r /tmp/requirements.txt

FROM ${BASE_IMAGE}

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    SYNC115_DATA_DIR=/data \
    TZ=Asia/Shanghai \
    PATH=/opt/venv/bin:$PATH

COPY --from=builder /opt/venv /opt/venv
WORKDIR /app
COPY app ./app
COPY healthcheck.py .
RUN mkdir -p /data

EXPOSE 8080
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD ["python", "/app/healthcheck.py"]
CMD ["python", "-m", "app"]
