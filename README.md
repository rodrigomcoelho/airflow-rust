# rust-airflow

Substituto em Rust do Apache Airflow 3.4.0: o mesmo stack do `docker-compose.yaml` (api-server,
CLI, schema do PostgreSQL, autenticação, scheduler, dag-processor, worker e triggerer) com os
serviços de longa duração em Rust. **DAGs e tasks continuam em Python**: o parser e a execução
rodam no CPython da imagem 3.4.0, que permanece no stack.

A UI 3.4.0 é servida pelo api-server. O contrato HTTP/CLI/DB é provado contra o original:
387/387 casos HTTP (fallback 0%), 183/183 CLI e 73/73 goldens. Estado, decisões e gaps aceitos
estão em [`rust/MAP.md`](rust/MAP.md) e [`rust/DECISIONS.md`](rust/DECISIONS.md).

## Pré-requisitos

- Docker Engine com Compose v2 (Docker Desktop ou colima no macOS).
- Porta **8080** livre: pare o stack de referência antes (`docker compose -p airflow-original ... down`).
- Alguns GB de disco e alguns minutos no primeiro build (compila os binários Rust em release).
- Nada de Python no host é necessário para **usar** o stack; o Python fica dentro da imagem.

## Instalar e subir

```bash
cp .env.example .env
```

Edite o `.env`:

- `FERNET_KEY` — cifra variables/connections em repouso. Gere com Python puro:
  `python3 -c "import base64,os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"`
- `AIRFLOW__API_AUTH__JWT_SECRET` — qualquer segredo aleatório (ex.: `openssl rand -hex 32`).
- `_AIRFLOW_WWW_USER_USERNAME` / `_AIRFLOW_WWW_USER_PASSWORD` — admin criado no primeiro boot
  (default `airflow`/`airflow`).

Suba o stack (o `airflow-init` roda `db migrate` e cria o admin):

```bash
docker compose -p airflow-rust -f compose.rust.yaml up -d --build
docker compose -p airflow-rust -f compose.rust.yaml ps        # espere todos "healthy"
curl -s http://localhost:8080/api/v2/monitor/health
```

## Acessar

- **UI:** <http://localhost:8080> — entre com o usuário/senha do `.env`.
- **API v2:** pegue um token e use `Authorization: Bearer`:

```bash
TOKEN=$(curl -s -X POST http://localhost:8080/auth/token \
  -H 'Content-Type: application/json' \
  -d '{"username":"airflow","password":"airflow"}' \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')

curl -s -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/v2/dags
curl -s -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/v2/version
```

## Rodar um DAG

O `dags/canary.py` já vem no repositório (Bash, XCom, retry e sensor assíncrono). Ele nasce pausado;
despause na UI ou pela API e dispare uma run manual:

```bash
curl -s -X PATCH -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"is_paused":false}' http://localhost:8080/api/v2/dags/canary

curl -s -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"primeira","logical_date":"2026-11-26T00:00:00Z"}' \
  http://localhost:8080/api/v2/dags/canary/dagRuns

curl -s -H "Authorization: Bearer $TOKEN" \
  http://localhost:8080/api/v2/dags/canary/dagRuns/primeira
curl -s -H "Authorization: Bearer $TOKEN" \
  http://localhost:8080/api/v2/dags/canary/dagRuns/primeira/taskInstances
```

Acompanhe a execução na UI (Graph/Grid) ou pelos endpoints acima. Os logs ficam em `logs/`.

## Adicionar seus DAGs

Coloque o arquivo `.py` em `dags/` (bind mount). O dag-processor parseia o bundle `dags-folder` e o
DAG aparece na UI/API em segundos. Use `airflow.sdk` e os providers da imagem 3.4.0; dependências
extras podem entrar por `_PIP_ADDITIONAL_REQUIREMENTS` no compose (rebuild/recreate dos serviços).

## CLI

O binário `airflow` da imagem é o Rust (comandos portados são nativos; o restante delega ao
original):

```bash
docker compose -p airflow-rust -f compose.rust.yaml exec airflow-apiserver airflow version
docker compose -p airflow-rust -f compose.rust.yaml exec airflow-apiserver airflow dags list

# shell isolado (profile debug)
docker compose -p airflow-rust -f compose.rust.yaml run --rm airflow-cli airflow dags list
```

## Parar e limpar

```bash
docker compose -p airflow-rust -f compose.rust.yaml down      # mantém o volume do Postgres
docker compose -p airflow-rust -f compose.rust.yaml down -v   # apaga o banco e recomeça do zero
```

## Problemas comuns

- **Porta 8080 ocupada** — é o stack de referência; pare-o antes (projeto `airflow-original`).
- **Serviço unhealthy** — veja `docker compose -p airflow-rust -f compose.rust.yaml logs <serviço>`;
  o api-server só sobe depois do `airflow-init` terminar.
- **Variables/connections falham ao gravar** — `FERNET_KEY` vazio ou inválido no `.env`.
- **Primeiro `up` demora** — é o build release dos binários Rust.
- **Permissão negada em `dags/`/`logs/` (Linux)** — ajuste `AIRFLOW_UID` no `.env` para `id -u`.

## Desenvolvimento

O port é provado por replay/goldens contra o Airflow 3.4.0 congelado em `reference/` (tag 3.4.0).
Para rodar os gates é preciso o stack original em 8080 e o `.venv` do repositório:

```bash
sh harness/all.sh                       # 73 goldens (cada harness reseta o DB)
```

Cada crate tem a sua suíte: `cargo test` em `rust/<crate>`.

Estado do port e decisões: [`rust/MAP.md`](rust/MAP.md) e [`rust/DECISIONS.md`](rust/DECISIONS.md).

## Segredos de desenvolvimento

Os fixtures gravados em `rust/app-cases/`, `rust/inputs/` e `harness/` e os scripts de harness usam o
segredo de desenvolvimento `rust-airflow-dev-jwt-secret-1f4b8c2e` para assinar os JWTs. É um valor
público, usado só para replay e testes: **nunca use esse valor em um deployment**. O stack empacotado
exige `AIRFLOW__API_AUTH__JWT_SECRET` no `.env`.

## Licença

Apache License 2.0. O projeto é uma implementação independente que reutiliza partes derivadas do
Apache Airflow 3.4.0; os arquivos copiados mantêm os cabeçalhos originais. Veja [`LICENSE`](LICENSE)
e [`NOTICE`](NOTICE) para a atribuição completa.
