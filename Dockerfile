# The Rust stack on top of the 3.4.0 image: the Python environment stays for the DAG parser, the
# worker bridge, the triggerer child and the Celery healthcheck; every long-running service is a
# Rust binary.
#
# ADR-001: `docker-compose.yaml` mirrors the reference services, ports, env, volumes and equivalent
# healthchecks.

# syntax=docker/dockerfile:1
FROM rust:1.99-bookworm AS build
WORKDIR /build
COPY Cargo.toml Cargo.lock /build/
COPY crates/ /build/crates/
# `include_str!` embeds the worker bridge and the triggerer child from this directory.
COPY scripts/ /build/scripts/
# One workspace build: the six binaries share the compiled dependencies.
RUN cargo build --release --locked \
      --bin run-original-stack --bin airflow --bin airflow-scheduler \
      --bin airflow-worker --bin airflow-triggerer --bin airflow-dagproc

FROM apache/airflow:3.4.0
USER root
COPY --from=build /build/target/release/run-original-stack /usr/local/bin/run-original-stack
COPY --from=build /build/target/release/airflow-scheduler /usr/local/bin/airflow-scheduler
COPY --from=build /build/target/release/airflow-worker /usr/local/bin/airflow-worker
COPY --from=build /build/target/release/airflow-triggerer /usr/local/bin/airflow-triggerer
COPY --from=build /build/target/release/airflow-dagproc /usr/local/bin/airflow-dagproc
# The healthchecks and the init service use the Rust CLI; `/home/airflow/.local/bin` comes first in
# the image's PATH, so the binary shadows the Python console script.
COPY --from=build /build/target/release/airflow /home/airflow/.local/bin/airflow
COPY scripts/dagproc_child.py /opt/airflow/scripts/dagproc_child.py
COPY scripts/extra_links_child.py /opt/airflow/scripts/extra_links_child.py
COPY scripts/metadata_child.py /opt/airflow/scripts/metadata_child.py
RUN set -eux; \
    dist="$(python3.13 -c 'import airflow, os; print(os.path.join(os.path.dirname(airflow.__file__), "ui", "dist"))')"; \
    ln -sfn "$dist" /opt/airflow/ui-dist; \
    mkdir -p /opt/airflow/dagproc-work; \
    chmod 755 /usr/local/bin/run-original-stack /usr/local/bin/airflow-scheduler \
      /usr/local/bin/airflow-worker /usr/local/bin/airflow-triggerer /usr/local/bin/airflow-dagproc \
      /home/airflow/.local/bin/airflow; \
    chown -R airflow:root /opt/airflow/scripts /opt/airflow/dagproc-work
USER airflow
