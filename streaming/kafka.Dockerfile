FROM apache/kafka@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f

USER root

RUN apk upgrade --no-cache \
    brotli-libs \
    busybox \
    busybox-binsh \
    ssl_client \
    libcrypto3 \
    libssl3 \
    openssl \
    libexpat \
    libfontenc \
    musl \
    musl-utils

USER appuser