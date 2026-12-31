English | [Português (Brasil)](README.pt-BR.md)

# rust-airflow

Apache Airflow 3.4.1 rewritten in Rust.

The repository implements the stack defined by the Apache Airflow 3.4.1 quickstart compose:
api-server (API v2, UI and `/execution/`), CLI, PostgreSQL schema, authentication, scheduler,
dag-processor, worker and triggerer. The long-running services are Rust binaries. **Dags and tasks
stay in Python**, on the CPython of the 3.4.1 image. The goal is that Python runs only user code;
**this is not reached yet**, see [Status](#status). Releases use the project's own SemVer (see
[Versions and releases](#versions-and-releases)); release images are published at
`ghcr.io/rodrigomcoelho/airflow-rust` for linux/amd64 and linux/arm64.

## Status

This section describes the `main` branch; [Performance](#performance-preliminary) names what it measured. The
[Quick start](#quick-start) installs the latest release, `0.3.3`; changes merged after <!-- x-release-please-version -->
it are not in that image.

Behaviour is compared with Apache Airflow 3.4.1 by the scripts in [`harness/`](harness/), which run
both stacks and compare the results; a nightly workflow is set up to run all of them. Passing
comparisons cover what they send, not every input. What is still missing is in
[`docs/FUNCTIONAL_GAPS.md`](docs/FUNCTIONAL_GAPS.md) and
[`docs/FUNCTIONAL_GAPS_SCHEDULER.md`](docs/FUNCTIONAL_GAPS_SCHEDULER.md), for example:

- no KubernetesExecutor, and only one Celery or one `LocalExecutor`;
- the worker sends no Celery events and answers only `ping`, so Flower does not see it;
- the Execution API supports only an HS512 `jwt_secret`;
- with a database root certificate file, the `require` and `verify-*` TLS modes also trust the
  system CAs.

| Part | Rust | Python that still runs |
| --- | --- | --- |
| api-server (API v2, UI, `/execution/`, auth) | front door | the original api-server, started next to it, answers what is not native; small children for plugin links, config, secrets backends, plugin timetables and plugin listeners (called after the commit) |
| scheduler | scheduling loop | children for executor callbacks and the task instance mutation hook; one child for plugin timetables and one for the Dag run listeners |
| dag-processor | manager | a child imports, parses and serializes Dag files and runs their callbacks |
| worker | worker and supervisor | Airflow's task runner, one fork per task; a full Python supervisor with remote logging, OpenTelemetry and a few other settings |
| triggerer | manager | a runner hosting the triggers |
| CLI | common commands | everything else runs `python -m airflow` |
| init (`airflow.cfg`, `db migrate`, admin user) | native | none |

The inventory probe [`harness/no-python/run.sh`](harness/no-python/run.sh) sends one minimal request
per operation and command and records which ones still reach Python
([list](harness/no-python/expected.txt)):

- **HTTP:** 36 of 190 operations. 33 are `/ui` data routes used by the React UI (the probe runs in
  React mode). The other three are `POST /api/v2/connections/enqueue-test`, `/security/users/list/` and
  `/pluginsv2`.
- **CLI:** 100 of 132 commands, as called with minimal arguments. Some of them are native with their
  usual flags (see [CLI](#cli)).

The probe does not see proxies that depend on data, flags or configuration (for example multi-team
deployments or another auth manager). Details, not all updated to the latest commit, are in
[`docs/PYTHON_FALLBACKS.md`](docs/PYTHON_FALLBACKS.md). Plan and decisions:
[`docs/MAP.md`](docs/MAP.md) and [`docs/DECISIONS.md`](docs/DECISIONS.md).

## Performance (preliminary)

### Against Apache Airflow 3.4.1

Release `0.3.3` (the published image) against the original, measured on 2026-12-31 on an arm64 Mac
(Docker VM with 4 vCPU and 8 GiB), same Dags and configuration, one stack at a time,
`dag_file_processor_timeout` raised to 1800 s on both. Harness: [`harness/bench`](harness/bench/README.md).

| Metric | 143 Dags: Airflow | 143 Dags: Rust | 1199 Dags: Airflow | 1199 Dags: Rust |
|---|---:|---:|---:|---:|
| Steady memory, all services (MiB) | ~1797 | ~767 | ~1856 | ~785 |
| Cold parse (s) | 26.9 | 8.6 | 70.0 | 22.8 |
| Dag file edit seen, p50 (s) | 0.54 | 1.55 | 2.33 | 0.53 |
| Dag file edit seen, p95 (s) | 2.49 | 3.11 | 11.03 | 2.31 |
| Dag file added / removed (s) | 0.71 / 2.07 | 0.91 / 0.89 | 2.14 / 1.98 | 0.38 / 1.09 |
| Throughput (tasks/s, 240 tasks) | 13.6 | 24.9 | 9.4 | 23.5 |
| Dag processor memory (MiB) | 229 | 147 | 256 | 169 |

Each value is the median of 3 runs; a run has 10 edits and one added and removed file. **The Rust
stack was slower to pick up an edited file and an added file with 143 Dags** (cause not
investigated), and its Postgres used more memory (included in the totals).

The dag processor was also run alone for a 10 minute window, on another set of Dag files, part of
them importing provider operators (one run per cell):

| Dag processor alone | 100 files: Airflow | 100 files: Rust | 1000 files: Airflow | 1000 files: Rust |
|---|---:|---:|---:|---:|
| First full parse (s) | 13.0 | 8.8 | 38.3 | 29.8 |
| CPU (% of one core) | 20 | 11 | 175 | 77 |
| Memory, mean working set (MiB) | 420 | 354 | 456 | 276 |

Other desktop programs were running on the host. The UI, the API under load and x86 were not
measured.

### Worker pre-import (Rust before and after)

Not a comparison with Airflow. Commit `46ed0bb8` against `eb78799e`, arm64 only, 3 interleaved
repetitions, 16 concurrent tasks (trivial / pandas / BigQuery hook):

| Rust worker | Before | After |
|---|---|---|
| Private memory per task (MiB) | 61 / 97 / 159 | 29 / 73 / 113 |
| Worker total (MiB) | 1096 / 1672 / 2673 | 601 / 1303 / 1954 |
| Time per task (ms) | 259 / 371 / 586 | 49 / 163 / 317 |
| Idle zygote, private (MiB) | 106 | 123 |

x86 and other operators were not measured. This change is in releases from `0.3.0` on.

## Quick start

This follows the Apache Airflow Docker Compose guide: fetch one compose file, initialize the
environment, initialize the database, start the stack, open the UI, run a DAG and clean up. The
same sequence is in [`scripts/quickstart.sh`](scripts/quickstart.sh), which CI runs end to end.

### Prerequisites

- Docker Engine with Compose v2.17 or newer (Docker Desktop or colima on macOS).
- On macOS with colima, run the quick start under your home directory (for example `~/airflow`):
  colima shares only the home directory with containers by default, so in `/tmp` or other paths the
  `dags/`, `logs/` and `config/` mounts are empty and the DAG never appears.
- At least 4 GB of memory for Docker (8 GB recommended) and about 10 GB of disk.
- Port **8080** free.
- `curl` and `openssl`.
- No Python, git clone or local build is needed for this path.

Release images are published for linux/amd64 and linux/arm64 (Apple Silicon runs them natively).
Build from source only if you want a modified image or unreleased code (see
[Build from source](#build-from-source)).

### Fetch the compose file

```bash
curl -Lfo docker-compose.yaml 'https://raw.githubusercontent.com/rodrigomcoelho/airflow-rust/v0.3.3/docker-compose.yaml' # x-release-please-version
```

The file is saved as `docker-compose.yaml` so the `docker compose` commands below find it without
`-f`.

### Initialize the environment

```bash
mkdir -p ./dags ./logs ./plugins ./config

id -u | sed 's/^/AIRFLOW_UID=/' > .env
openssl rand -base64 32 | tr '+/' '-_' | sed 's/^/FERNET_KEY=/' >> .env
openssl rand -hex 32 | sed 's/^/AIRFLOW__API_AUTH__JWT_SECRET=/' >> .env
printf '%s\n' AIRFLOW__CORE__LOAD_EXAMPLES=false _AIRFLOW_WWW_USER_USERNAME=airflow _AIRFLOW_WWW_USER_PASSWORD=airflow >> .env
```

These commands work unchanged in bash, zsh and fish. Fetch the example DAG:

```bash
curl -Lfo dags/canary.py 'https://raw.githubusercontent.com/rodrigomcoelho/airflow-rust/v0.3.3/dags/canary.py' # x-release-please-version
```

`AIRFLOW_UID` owns the bind-mounted directories; on macOS set it to `50000` if you see file
ownership warnings. `FERNET_KEY` encrypts variables and connections at rest, and
`AIRFLOW__API_AUTH__JWT_SECRET` signs API tokens. `AIRFLOW__CORE__LOAD_EXAMPLES=false` keeps the
first parse to the DAGs in `dags/` (the stack default is `true`). The `curl` above puts the example
DAG used below in `dags/`.

The compose file comes from the latest tagged release and defaults to that release's image. To run
another release, add `AIRFLOW_IMAGE_NAME=ghcr.io/rodrigomcoelho/airflow-rust:X.Y.Z` to `.env`; the
[Versions and releases](#versions-and-releases) section lists the tags.

### Initialize the database

```bash
docker compose up airflow-init
```

The init service seeds `config/airflow.cfg`, runs `db migrate` and creates the admin user
(`airflow`/`airflow`). It exits with code 0 when done.

### Start the stack

```bash
docker compose up -d
docker compose ps   # wait until the seven services are healthy
```

### Web UI

The image ships two UIs. The default is the Rust (Dioxus) rebuild. It owns all 82
page routes of the Airflow 3.4.1 router. Other paths (FAB security pages, legacy `/pluginsv2`,
unknown top-level URLs) and multi-team deployments with an auth manager other than
`SimpleAuthManager` still use the Python/React fallback; `core.multi_team` with `SimpleAuthManager`
runs natively in the Rust UI.

To use the React UI instead, set the mode to `react` and recreate the API server (no rebuild is
needed):

```bash
printf '%s\n' AIRFLOW__RUST_UI__MODE=react >> .env
docker compose up -d --force-recreate airflow-apiserver
```

The equivalent `airflow.cfg` option is `[rust_ui] mode = rust|react`; valid values are `rust` (the
default) and `react`, and an empty or unknown value uses `rust` (an invalid value logs one startup
warning). `AIRFLOW__RUST_UI__MODE` overrides `airflow.cfg`; an empty variable still counts as set,
so remove the line rather than leaving it blank.

### Access the UI and API

- **UI:** <http://localhost:8080> — sign in with `airflow`/`airflow` (or the credentials from
  `.env`).
- **API v2:** get a token and send it as `Authorization: Bearer`:

```bash
curl -s http://localhost:8080/api/v2/monitor/health

curl -s -X POST http://localhost:8080/auth/token \
  -H 'Content-Type: application/json' \
  -d '{"username":"airflow","password":"airflow"}' \
  | sed -n 's/.*"access_token":"\([^"]*\)".*/Authorization: Bearer \1/p' > .auth-header

curl -s -H @.auth-header http://localhost:8080/api/v2/dags
curl -s -H @.auth-header http://localhost:8080/api/v2/version
```

`.auth-header` holds the bearer token and works unchanged in bash, zsh and fish. The token expires;
rerun the login command to refresh it.

### Run the example DAG

The canary is manual-only and starts paused. Unpause it and create a run:

```bash
curl -s -X PATCH -H @.auth-header -H 'Content-Type: application/json' \
  -d '{"is_paused":false}' http://localhost:8080/api/v2/dags/canary

curl -s -X POST -H @.auth-header -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"quickstart","logical_date":"2026-11-26T00:00:00Z"}' \
  http://localhost:8080/api/v2/dags/canary/dagRuns

curl -s -H @.auth-header \
  http://localhost:8080/api/v2/dags/canary/dagRuns/quickstart
```

Repeat the last command (or watch Graph/Grid in the UI) until `state` is `success`. The retry task
fails once on purpose and the deferred sensor waits five seconds, so the run takes a few seconds.
Task logs are in `logs/`. The script waits with a timeout.

### Clean up

```bash
docker compose down -v
rm -f .auth-header
```

This removes the containers, the Postgres volume and the `.auth-header` token file. Remove the
directory as well to start from scratch.

The commands above are the same sequence as [`scripts/quickstart.sh`](scripts/quickstart.sh);
`.github/workflows/quickstart.yml` runs that script in a fresh directory on every push to `main` and on pull requests that change code.

## Versions and releases

rust-airflow uses its own [Semantic Versioning](https://semver.org/), starting at `0.1.0`. The
Apache Airflow version is compatibility metadata, not the project version: `airflow version` and
`GET /api/v2/version` keep reporting `3.4.1` for parity, and the same value is in the
`io.github.rodrigomcoelho.airflow-rust.airflow-version` image label.

| rust-airflow | Apache Airflow |
| --- | --- |
| `0.1.x` to `0.3.x` (latest: `0.3.3`) | `3.4.1` | <!-- x-release-please-version -->

Release images are published for linux/amd64 and linux/arm64 under
`ghcr.io/rodrigomcoelho/airflow-rust`:

| Tag | Meaning |
| --- | --- |
| `latest` | newest stable release; moves only on a stable release |
| `X.Y.Z` | exact stable release, pinned |
| `X.Y` | newest patch of a minor line |
| `X` | newest release of a major line, from `1.0.0` on |
| `X.Y.Z-rc.N` | release candidate for testing; never `latest` |

Only release candidates and releases publish images. Every push to `main` builds and
smoke-tests both architectures; a pull request does it for amd64 only, and not at all when it changes
only documentation or harness scripts. Neither publishes anything. To run unreleased code, build from
a checkout with `compose.build.yaml` (see [Build from source](#build-from-source)).

Release candidates are announced as GitHub pre-releases with a compose file pinned to the RC image
and `SHA256SUMS`. Test one in a directory with the `.env` from the quick start:

```bash
curl -Lfo docker-compose.yaml \
  https://github.com/rodrigomcoelho/airflow-rust/releases/download/v0.1.0-rc.1/docker-compose.yaml
docker compose up airflow-init
docker compose up -d
```

To reuse an existing compose file, set
`AIRFLOW_IMAGE_NAME=ghcr.io/rodrigomcoelho/airflow-rust:0.1.0-rc.1` instead.

Every RC image is signed with cosign keyless (GitHub OIDC) and carries SBOM and provenance
attestations from the native build. Verify the signature before running a release, with cosign v3
(cosign 2.4.1 answers `no signatures found`):

```bash
cosign verify ghcr.io/rodrigomcoelho/airflow-rust:0.1.0 \
  --certificate-identity https://github.com/rodrigomcoelho/airflow-rust/.github/workflows/release-candidate.yml@refs/heads/main \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

The process, the promotion check and the maintainer steps are in [`RELEASING.md`](RELEASING.md).

Before you upgrade an existing installation, read
[Upgrading and rolling back](docs/UPGRADING.md).

## Build from source

Use this path from a repository checkout when you want to build the image locally (including for
your own architecture or a modified Dockerfile) or work on the code:

```bash
git clone https://github.com/rodrigomcoelho/airflow-rust.git
cd airflow-rust

cp .env.example .env
# Fill FERNET_KEY and AIRFLOW__API_AUTH__JWT_SECRET with the openssl commands from the quick start.
# On Linux, set AIRFLOW_UID to `id -u`; on macOS, 50000 is fine.

docker compose -p airflow-rust -f docker-compose.yaml -f compose.build.yaml up -d --build
docker compose -p airflow-rust -f docker-compose.yaml -f compose.build.yaml ps
```

`compose.build.yaml` adds the Dockerfile context and tags the image `rust-airflow:local`. The
published stack needs only `docker-compose.yaml`.

## Add your DAGs

Put a `.py` file in `dags/` (bind mount). The dag-processor parses the `dags-folder` bundle and the
DAG shows up in the UI/API after the next parse. Use `airflow.sdk` and the providers already in the
3.4.1 image. The packaged compose pins `_PIP_ADDITIONAL_REQUIREMENTS` to empty; to add Python
packages, extend the `Dockerfile` and build with `compose.build.yaml`.

## CLI

Run these from the directory with your compose file:

```bash
docker compose exec airflow-apiserver airflow version
docker compose exec airflow-apiserver airflow dags list

# isolated shell (profile debug)
docker compose run --rm airflow-cli airflow dags list
```

On `main`, `version`, `config list`/`get-value`, `dags list`, `pools`, `variables`, `connections`,
`jobs check`, `users create`/`list`/`delete`, `db migrate`/`check`/`check-migrations`/`reset`/
`shell`, `scheduler`, `triggerer`, `dag-processor` and `celery worker` are native, but not in every
shape (`celery worker` accepts only `-q` and `-n`). Anything else runs `python -m airflow` in the
image, or `scripts/run-original-cli.sh` in a development checkout.

## Scheduler

The native scheduler covers the subset inventoried in
[`docs/FUNCTIONAL_GAPS_SCHEDULER.md`](docs/FUNCTIONAL_GAPS_SCHEDULER.md); a Dag feature it cannot
run yet leaves a `scheduler unsupported feature` row in `dag_warning` instead of failing silently.
To run the reference 3.4.1 scheduler instead, stop the native one and start the reference service
of the stack (development checkout):

```bash
docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml up -d airflow-scheduler
```

`scripts/run-original-stack.sh` starts the whole reference stack the same way; delete the
`scheduler unsupported feature` warnings first (see `docs/FUNCTIONAL_GAPS_SCHEDULER.md`).

## Troubleshooting

- **Port 8080 busy** — it is the reference stack; stop it first (project `airflow-original`).
- **Service unhealthy** — check `docker compose logs <service>`; the api-server only starts after
  `airflow-init` completes.
- **Variables/connections fail to save** — `FERNET_KEY` is empty or invalid in `.env`.
- **First `up` is slow** — the image is large; the first pull depends on your network. A local build
  also compiles the Rust binaries in release.
- **Permission denied on `dags/`/`logs/` (Linux)** — set `AIRFLOW_UID` in `.env` to `id -u`.
- **Task stays queued** — tasks are routed to their own `queue` (as in Airflow), so a worker must
  listen to that queue. Start one with `airflow celery worker -q my_queue` (comma-separated for
  several, e.g. `-q default,my_queue`) or use `airflow-worker -q my_queue`; with no flag the worker
  serves `[operators] default_queue`.
- **Apple Silicon** — the published image includes `linux/arm64`, so it runs natively; no emulation
  or local build is needed.

## Development

The port is checked by comparisons, replay and goldens against the frozen Apache Airflow 3.4.1 (tag 3.4.1). A
full gate needs the reference stack on port 8080 (compose project `airflow-original`) and the
repository `.venv` (the 3.4.1 Python environment used by the scripts):

```bash
sh harness/all.sh            # every step; each harness resets the DB
sh harness/all.sh --replay   # also the recorded HTTP and CLI corpora (slow)
```

The crates live in one Cargo workspace at the root. Build and test everything from there, or pick
one crate:

```bash
cargo build --workspace --locked
cargo test --workspace --locked
cargo test -p airflow-auth
```

Before pushing, run `cargo fmt --all` and `cargo clippy --workspace --all-targets --locked -- -D warnings`; CI runs both on every pull request and on `main`. A pull request skips the heavy jobs when it changes only documentation or harness scripts, or when only those changed since a head that already passed (`.github/actions/light-change`).

State and decisions: [`docs/MAP.md`](docs/MAP.md) and [`docs/DECISIONS.md`](docs/DECISIONS.md).

## Compose files

Five files: the published Rust stack, the reference stack, a local build overlay, and two harness
overlays. `docker-compose.yaml` is the one users run.

### `docker-compose.yaml`

The Rust stack, with the image tag pinned to the release that ships the file. Same services,
ports and volumes as the reference, with equivalent healthchecks; the long-running services are Rust
binaries, with the Python processes listed in [Status](#status). This is the stack users run:

```bash
docker compose -p airflow-rust -f docker-compose.yaml up -d
```

### `compose.reference.yaml`

The unmodified Apache Airflow 3.4.1 quickstart compose. It is the reference stack the port is
compared against and runs as project `airflow-original`:

```bash
docker compose -p airflow-original -f compose.reference.yaml up -d
```

### `compose.build.yaml`

The local build overlay. It adds the Dockerfile context to the services and tags the image
`rust-airflow:local`; use it from a checkout:

```bash
docker compose -p airflow-rust -f docker-compose.yaml -f compose.build.yaml up -d --build
```

### `compose.harness.yaml`

Overlay for the reference stack used by the parity harness. It publishes Postgres on
`127.0.0.1:${AIRFLOW_DB_PORT:-15432}` and Redis on `127.0.0.1:${AIRFLOW_REDIS_PORT:-16379}` so the
Rust binaries on the host can reach them; the loopback binding keeps the development credentials
off the LAN:

```bash
docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml up -d
```

### `compose.execution.yaml`

Overlay for the reference stack that points the Python Celery worker at the native Rust Execution
API on the host (`host.docker.internal:18093`). `harness/execution/run.sh` uses it:

```bash
docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml \
  -f compose.execution.yaml up -d airflow-worker
```

## Development secrets

The fixtures recorded in `harness/fixtures/rust/app-cases/`, `harness/fixtures/rust/inputs/` and
`harness/`, and the harness scripts,
use the development secret `rust-airflow-dev-jwt-secret-1f4b8c2e` to sign JWTs. It is a public
value, used only for replay and tests: **never use it in a deployment**. The packaged stack requires
`AIRFLOW__API_AUTH__JWT_SECRET` in `.env`.

## License

Apache License 2.0. This is an independent implementation that reuses parts derived from Apache
Airflow 3.4.1; copied files keep their original headers. See [`LICENSE`](LICENSE) and
[`NOTICE`](NOTICE) for the full attribution.
