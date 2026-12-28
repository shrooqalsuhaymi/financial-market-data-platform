FROM python:3.12-slim@sha256:df5f432ededef71dda688441d1e57f631b2427541ac6cce5cf65da41745d3f76

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

RUN groupadd --gid 10001 streaming \
    && useradd --uid 10001 \
       --gid 10001 \
       --create-home streaming

COPY requirements.txt requirements-streaming.txt ./

RUN python -m pip install --no-cache-dir \
    --only-binary=:all: \
    --upgrade "pip==26.3.1" \
    && python -m pip install --no-cache-dir \
       --only-binary=:all: \
       -r requirements.txt \
       -r requirements-streaming.txt \
    && python -m pip check

COPY --chown=10001:10001 database.py storage.py ./

COPY --chown=10001:10001 \
    streaming/producer.py \
    streaming/consumer.py \
    streaming/archive_consumer.py \
    streaming/archive_storage.py \
    streaming/kafka_offsets.py \
    ./streaming/

USER 10001:10001

CMD ["python", "-m", "streaming.producer", "--continuous"]