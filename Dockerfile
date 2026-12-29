# syntax=docker/dockerfile:1
# The Rust stack on top of the 3.4.1 image: the Python environment stays for the DAG parser, the
# worker bridge and the triggerer child; every long-running service is a Rust binary.
#
# ADR-001: `docker-compose.yaml` mirrors the reference services, ports, env, volumes and equivalent
# healthchecks.

# cargo-chef pins the dependency build: the recipe only changes with a manifest or the lockfile, so
# a source-only edit reuses the `cook` layers instead of recompiling every crate. The image is
# `rust:1.99-bookworm` plus cargo-chef 0.1.78, pinned by digest.
FROM lukemathwalker/cargo-chef:0.1.78-rust-1.99-bookworm@sha256:022ee6109960abe8e3e34588f5ce1ba03d5005b03a489f7534dba9bc0c1fae76 AS chef
WORKDIR /build

FROM chef AS planner
COPY Cargo.toml Cargo.lock /build/
COPY crates/ /build/crates/
RUN cargo chef prepare --recipe-path recipe.json

# The Dioxus client is architecture-independent: build it once on the build platform and copy the
# same public directory into both arch images. `DX_VERSION` pins the CLI, `Cargo.lock` pins
# wasm-bindgen (0.2.130) and `dx` downloads the matching wasm-bindgen CLI plus binaryen 127.
# Trixie is required by the dx release binary (GLIBC 2.39); the wasm output does not depend on it.
FROM --platform=$BUILDPLATFORM rust:1.99-trixie AS ui
WORKDIR /build
ENV CARGO_TARGET_DIR=/build/target
ENV DX_HOME=/root/.dx
ARG DX_VERSION=0.7.10
RUN set -eux; \
    rustup target add wasm32-unknown-unknown; \
    arch="$(uname -m)"; \
    case "$arch" in \
      x86_64) target=x86_64-unknown-linux-gnu ;; \
      aarch64) target=aarch64-unknown-linux-gnu ;; \
      *) echo "unsupported build architecture: $arch" >&2; exit 1 ;; \
    esac; \
    base="https://github.com/DioxusLabs/dioxus/releases/download/v${DX_VERSION}/dx-${target}"; \
    curl -fsSL "$base.tar.gz" -o /tmp/dx.tar.gz; \
    curl -fsSL "$base.sha256" -o /tmp/dx.sha256; \
    expected="$(grep '\.tar\.gz$' /tmp/dx.sha256 | awk '{print $1}')"; \
    echo "$expected  /tmp/dx.tar.gz" | sha256sum -c -; \
    tar -xzf /tmp/dx.tar.gz -C /usr/local/bin dx; \
    dx --version
COPY Cargo.toml Cargo.lock /build/
COPY crates/ /build/crates/
COPY scripts/ /build/scripts/
RUN --mount=type=cache,target=/usr/local/cargo/registry,sharing=locked \
    --mount=type=cache,target=/build/target,sharing=locked \
    --mount=type=cache,target=/root/.dx,sharing=locked \
    ./scripts/build-rust-ui.sh && \
    cp -R "$CARGO_TARGET_DIR/dx/airflow-ui/release/web/public" /opt/airflow-ui

# The React plugin island the UI imports from `/static/rust-ui/plugin-host/`. Plain ES module, so it
# is built once on the build platform; `npm ci` takes exactly what the lockfile pins.
FROM --platform=$BUILDPLATFORM node:22-bookworm-slim@sha256:c88745c2d38bc82ba20d2bdfdb18423b1d2b8968dbcfc6dbae140044ed14b31e AS plugin-host
WORKDIR /build
COPY crates/airflow-ui/plugin-host/package.json crates/airflow-ui/plugin-host/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY crates/airflow-ui/plugin-host/ ./
RUN npm run build

FROM chef AS build
WORKDIR /build
COPY --from=planner /build/recipe.json recipe.json
# Compile the six binaries' dependencies before the sources: the layer survives source edits.
RUN cargo chef cook --release --locked --recipe-path recipe.json \
      --bin run-original-stack --bin airflow --bin airflow-scheduler \
      --bin airflow-worker --bin airflow-triggerer --bin airflow-dagproc
COPY Cargo.toml Cargo.lock /build/
COPY crates/ /build/crates/
# `include_str!` embeds the worker bridge and the triggerer child from this directory.
COPY scripts/ /build/scripts/
# One workspace build: the six binaries share the compiled dependencies.
RUN cargo build --release --locked \
      --bin run-original-stack --bin airflow --bin airflow-scheduler \
      --bin airflow-worker --bin airflow-triggerer --bin airflow-dagproc

FROM apache/airflow:3.4.1
USER root
COPY --from=build /build/target/release/run-original-stack /usr/local/bin/run-original-stack
COPY --from=build /build/target/release/airflow-scheduler /usr/local/bin/airflow-scheduler
COPY --from=build /build/target/release/airflow-worker /usr/local/bin/airflow-worker
COPY --from=build /build/target/release/airflow-triggerer /usr/local/bin/airflow-triggerer
COPY --from=build /build/target/release/airflow-dagproc /usr/local/bin/airflow-dagproc
# The scheduler/dagproc/triggerer healthchecks and the init service use the Rust CLI;
# `/home/airflow/.local/bin` comes first in the image's PATH, so the binary shadows the Python
# console script.
COPY --from=build /build/target/release/airflow /home/airflow/.local/bin/airflow
# Both UIs ship in the image: the default Rust UI client under `/opt/airflow/ui-rust` (served at
# `/static/rust-ui/`) and the 3.4.0 React dist (fallback and `AIRFLOW__RUST_UI__MODE=react`).
# `RUST_UI_DIST`/`DIOXUS_PUBLIC_PATH` tell the front door where they are.
COPY --from=ui /opt/airflow-ui /opt/airflow/ui-rust
COPY --from=plugin-host /build/dist/plugin-host.js /opt/airflow/ui-rust/plugin-host/plugin-host.js
ENV DIOXUS_PUBLIC_PATH=/opt/airflow/ui-rust
COPY scripts/dagproc_child.py /opt/airflow/scripts/dagproc_child.py
COPY scripts/extra_links_child.py /opt/airflow/scripts/extra_links_child.py
COPY scripts/metadata_child.py /opt/airflow/scripts/metadata_child.py
COPY scripts/listener_child.py /opt/airflow/scripts/listener_child.py
COPY scripts/metadata_reference_child.py /opt/airflow/scripts/metadata_reference_child.py
COPY scripts/backfill_timetable_child.py /opt/airflow/scripts/backfill_timetable_child.py
COPY scripts/original_site /opt/airflow/scripts/original_site
ENV RUST_ORIGINAL_SITE=/opt/airflow/scripts/original_site
RUN set -eux; \
    dist="$(python3.13 -c 'import airflow, os; print(os.path.join(os.path.dirname(airflow.__file__), "ui", "dist"))')"; \
    ln -sfn "$dist" /opt/airflow/ui-dist; \
    mkdir -p /opt/airflow/dagproc-work; \
    chmod 755 /usr/local/bin/run-original-stack /usr/local/bin/airflow-scheduler \
      /usr/local/bin/airflow-worker /usr/local/bin/airflow-triggerer /usr/local/bin/airflow-dagproc \
      /home/airflow/.local/bin/airflow; \
    chown -R airflow:root /opt/airflow/scripts /opt/airflow/dagproc-work
USER airflow
