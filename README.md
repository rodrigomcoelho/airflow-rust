English | [Português (Brasil)](README.pt-BR.md)

# rust-airflow

Apache Airflow 3.4.0 rewritten in Rust.

The repository implements the stack defined by the Apache Airflow 3.4.0 quickstart compose:
api-server (API v2, UI and `/execution/`), CLI, PostgreSQL schema, authentication, scheduler,
dag-processor, worker and triggerer. Every long-running service is a Rust binary. **DAGs and tasks
stay in Python**: DAG parsing and task execution run on the CPython of the 3.4.0 image, which
remains part of the stack.

## Status

The observable contract is tested against Apache Airflow 3.4.0: 387/387 recorded HTTP cases with
0% fallback, 183/183 recorded CLI cases (unported subcommands are replayed through the Python CLI),
and 73/73 harness goldens. The UI is the 3.4.0 UI served by the api-server. State, decisions and accepted gaps are in [`rust/MAP.md`](rust/MAP.md) and
[`rust/DECISIONS.md`](rust/DECISIONS.md).

| Part | Implementation |
| --- | --- |
| api-server (API v2, UI, `/execution/`, auth) | Rust front door; the Python api-server runs in the container as the fallback for routes outside the recorded corpus |
| scheduler | Rust |
| dag-processor | Rust manager; a CPython child imports and parses DAG files |
| worker | Rust worker; a CPython child runs each task |
| triggerer | Rust manager; a CPython child runs each trigger |
| CLI | Rust binary for the commands the stack uses |
| init (`db migrate`, admin user) | Rust |
| DAGs and tasks | Python, unchanged `airflow.sdk` code |

## Quick start

Prerequisites:

- Docker Engine with Compose v2 (Docker Desktop or colima on macOS).
- Port **8080** free: stop the reference stack first
  (`docker compose -p airflow-original -f docker-compose.yaml down`).
- A few GB of disk and a few minutes for the first build (compiles the Rust binaries in release).
- No Python on the host is needed to run the stack; Python stays inside the image.

Create `.env` and fill it in:

```bash
cp .env.example .env
```

- `FERNET_KEY` encrypts variables and connections at rest. Generate one:
  `python3 -c "import base64,os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"`.
- `AIRFLOW__API_AUTH__JWT_SECRET` signs API tokens. Generate one with `openssl rand -hex 32`.
- `_AIRFLOW_WWW_USER_USERNAME` / `_AIRFLOW_WWW_USER_PASSWORD` are the admin created on first boot
  (default `airflow`/`airflow`).

Start the stack (`airflow-init` runs `db migrate` and creates the admin):

```bash
docker compose -p airflow-rust -f compose.rust.yaml up -d --build
docker compose -p airflow-rust -f compose.rust.yaml ps   # wait for every service to be healthy
curl -s http://localhost:8080/api/v2/monitor/health
```

## Access the UI and API

- **UI:** <http://localhost:8080> — sign in with the credentials from `.env`.
- **API v2:** get a token and send it as `Authorization: Bearer`:

```bash
TOKEN=$(curl -s -X POST http://localhost:8080/auth/token \
  -H 'Content-Type: application/json' \
  -d '{"username":"airflow","password":"airflow"}' \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')

curl -s -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/v2/dags
curl -s -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/v2/version
```

If you changed the admin credentials, use them in the token request.

## Run the canary DAG

`dags/canary.py` ships with the repository (Bash, XCom, retry and an async sensor). It starts
paused; unpause it in the UI or through the API, then create a manual run:

```bash
curl -s -X PATCH -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"is_paused":false}' http://localhost:8080/api/v2/dags/canary

curl -s -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"first","logical_date":"2026-11-26T00:00:00Z"}' \
  http://localhost:8080/api/v2/dags/canary/dagRuns

curl -s -H "Authorization: Bearer $TOKEN" \
  http://localhost:8080/api/v2/dags/canary/dagRuns/first
curl -s -H "Authorization: Bearer $TOKEN" \
  http://localhost:8080/api/v2/dags/canary/dagRuns/first/taskInstances
```

Follow the run in the UI (Graph/Grid) or through the endpoints above. Task logs are in `logs/`.

## Add your DAGs

Put a `.py` file in `dags/` (bind mount). The dag-processor parses the `dags-folder` bundle and the
DAG shows up in the UI/API after the next parse. Use `airflow.sdk` and the providers already in the
3.4.0 image. The packaged compose pins `_PIP_ADDITIONAL_REQUIREMENTS` to empty; to add Python
packages, extend the `Dockerfile`.

## CLI

The image ships the Rust `airflow` binary:

```bash
docker compose -p airflow-rust -f compose.rust.yaml exec airflow-apiserver airflow version
docker compose -p airflow-rust -f compose.rust.yaml exec airflow-apiserver airflow dags list

# isolated shell (profile debug)
docker compose -p airflow-rust -f compose.rust.yaml run --rm airflow-cli airflow dags list
```

`version`, `config`, `db migrate`, `dags list`, `pools|connections|variables list`, `users create`,
`jobs check`, `scheduler`, `triggerer`, `dag-processor` and `celery worker` are native. In a
development checkout, unported subcommands are routed to the Python CLI of the reference stack; the
packaged stack implements the commands above.

## Stop and clean

```bash
docker compose -p airflow-rust -f compose.rust.yaml down      # keeps the Postgres volume
docker compose -p airflow-rust -f compose.rust.yaml down -v   # deletes the database and starts over
```

## Troubleshooting

- **Port 8080 busy** — it is the reference stack; stop it first (project `airflow-original`).
- **Service unhealthy** — check `docker compose -p airflow-rust -f compose.rust.yaml logs <service>`;
  the api-server only starts after `airflow-init` completes.
- **Variables/connections fail to save** — `FERNET_KEY` is empty or invalid in `.env`.
- **First `up` is slow** — it is the release build of the Rust binaries.
- **Permission denied on `dags/`/`logs/` (Linux)** — set `AIRFLOW_UID` in `.env` to `id -u`.

## Development

The port is checked by replay and goldens against the frozen Apache Airflow 3.4.0 (tag 3.4.0). A
full gate needs the reference stack on port 8080 (compose project `airflow-original`) and the
repository `.venv` (the 3.4.0 Python environment used by the scripts):

```bash
sh harness/all.sh            # 73 goldens; each harness resets the DB
sh harness/all.sh --replay   # also the recorded HTTP and CLI corpora (slow)
```

Every crate has its own suite. There is no Cargo workspace at the root: run `cargo test` from the
crate directory, for example:

```bash
cd rust/auth && cargo test
```

State and decisions: [`rust/MAP.md`](rust/MAP.md) and [`rust/DECISIONS.md`](rust/DECISIONS.md).

## Compose files

Four compose files; `compose.rust.yaml` is the one you run.

### `docker-compose.yaml`

The unmodified Apache Airflow 3.4.0 quickstart compose. It is the reference stack the port is
compared against and runs as project `airflow-original`:

```bash
docker compose -p airflow-original -f docker-compose.yaml up -d
```

### `compose.rust.yaml`

The Rust stack. Same services, ports, volumes and Airflow environment as the reference, with
equivalent healthchecks; every long-running service is a Rust binary and Python stays only for DAG
parsing and task execution. This is the stack users run:

```bash
docker compose -p airflow-rust -f compose.rust.yaml up -d --build
```

### `compose.harness.yaml`

Overlay for the reference stack used by the parity harness. It publishes Postgres on
`127.0.0.1:${AIRFLOW_DB_PORT:-15432}` and Redis on `127.0.0.1:${AIRFLOW_REDIS_PORT:-16379}` so the
Rust binaries on the host can reach them; the loopback binding keeps the development credentials
off the LAN:

```bash
docker compose -p airflow-original -f docker-compose.yaml -f compose.harness.yaml up -d
```

### `compose.execution.yaml`

Overlay for the reference stack that points the Python Celery worker at the native Rust Execution
API on the host (`host.docker.internal:18093`). `harness/execution/run.sh` uses it:

```bash
docker compose -p airflow-original -f docker-compose.yaml -f compose.harness.yaml \
  -f compose.execution.yaml up -d airflow-worker
```

## Development secrets

The fixtures recorded in `rust/app-cases/`, `rust/inputs/` and `harness/`, and the harness scripts,
use the development secret `rust-airflow-dev-jwt-secret-1f4b8c2e` to sign JWTs. It is a public
value, used only for replay and tests: **never use it in a deployment**. The packaged stack requires
`AIRFLOW__API_AUTH__JWT_SECRET` in `.env`.

## License

Apache License 2.0. This is an independent implementation that reuses parts derived from Apache
Airflow 3.4.0; copied files keep their original headers. See [`LICENSE`](LICENSE) and
[`NOTICE`](NOTICE) for the full attribution.
