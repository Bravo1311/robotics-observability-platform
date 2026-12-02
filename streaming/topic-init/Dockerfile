FROM docker.redpanda.com/redpandadata/redpanda:v25.3.11

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends jq \
    && rm -rf /var/lib/apt/lists/*

USER redpanda