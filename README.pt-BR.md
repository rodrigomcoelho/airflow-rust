[English](README.md) | Português (Brasil)

# rust-airflow

O Apache Airflow 3.4.0 reescrito em Rust.

O repositório implementa o stack definido pelo compose quickstart do Apache Airflow 3.4.0:
api-server (API v2, UI e `/execution/`), CLI, schema do PostgreSQL, autenticação, scheduler,
dag-processor, worker e triggerer. Todo serviço de longa duração é um binário Rust. **DAGs e tasks
continuam em Python**: o parsing das DAGs e a execução das tasks rodam no CPython da imagem 3.4.0,
que continua fazendo parte do stack.

## Status

O contrato observável é testado contra o Apache Airflow 3.4.0: 387/387 casos HTTP gravados com 0%
de fallback, 183/183 casos de CLI gravados (subcomandos não portados são reproduzidos pela CLI
Python) e 73/73 goldens do harness. A UI é a do Airflow 3.4.0, servida pelo api-server. Estado,
decisões e gaps aceitos estão em [`rust/MAP.md`](rust/MAP.md) e [`rust/DECISIONS.md`](rust/DECISIONS.md).

| Parte | Implementação |
| --- | --- |
| api-server (API v2, UI, `/execution/`, autenticação) | Front door em Rust; o api-server Python roda no container como fallback para rotas fora do corpus gravado |
| scheduler | Rust |
| dag-processor | Gerenciador Rust; um filho CPython importa e faz o parse dos arquivos de DAG |
| worker | Worker Rust; um filho CPython executa cada task |
| triggerer | Gerenciador Rust; um filho CPython executa cada trigger |
| CLI | Binário Rust para os comandos que o stack usa |
| init (`db migrate`, usuário admin) | Rust |
| DAGs e tasks | Python, código `airflow.sdk` sem alteração |

## Início rápido

Pré-requisitos:

- Docker Engine com Compose v2 (Docker Desktop ou colima no macOS).
- Porta **8080** livre: pare o stack de referência antes
  (`docker compose -p airflow-original -f docker-compose.yaml down`).
- Alguns GB de disco e alguns minutos no primeiro build (compila os binários Rust em release).
- Nenhum Python no host é necessário para rodar o stack; o Python fica dentro da imagem.

Crie o `.env` e preencha:

```bash
cp .env.example .env
```

- `FERNET_KEY` cifra variables e connections em repouso. Gere uma:
  `python3 -c "import base64,os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"`.
- `AIRFLOW__API_AUTH__JWT_SECRET` assina os tokens da API. Gere com `openssl rand -hex 32`.
- `_AIRFLOW_WWW_USER_USERNAME` / `_AIRFLOW_WWW_USER_PASSWORD` são o admin criado no primeiro boot
  (default `airflow`/`airflow`).

Suba o stack (o `airflow-init` roda `db migrate` e cria o admin):

```bash
docker compose -p airflow-rust -f compose.rust.yaml up -d --build
docker compose -p airflow-rust -f compose.rust.yaml ps   # espere todos os serviços ficarem healthy
curl -s http://localhost:8080/api/v2/monitor/health
```

## Acessar a UI e a API

- **UI:** <http://localhost:8080> — entre com as credenciais do `.env`.
- **API v2:** pegue um token e envie em `Authorization: Bearer`:

```bash
TOKEN=$(curl -s -X POST http://localhost:8080/auth/token \
  -H 'Content-Type: application/json' \
  -d '{"username":"airflow","password":"airflow"}' \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')

curl -s -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/v2/dags
curl -s -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/v2/version
```

Se você mudou as credenciais do admin, use-as na requisição do token.

## Rodar o DAG canário

O `dags/canary.py` vem no repositório (Bash, XCom, retry e sensor assíncrono). Ele nasce pausado;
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

Acompanhe a execução na UI (Graph/Grid) ou pelos endpoints acima. Os logs das tasks ficam em
`logs/`.

## Adicionar seus DAGs

Coloque um arquivo `.py` em `dags/` (bind mount). O dag-processor faz o parse do bundle
`dags-folder` e a DAG aparece na UI/API no próximo parse. Use `airflow.sdk` e os providers que já
vêm na imagem 3.4.0. O compose empacotado fixa `_PIP_ADDITIONAL_REQUIREMENTS` como vazio; para
adicionar pacotes Python, estenda o `Dockerfile`.

## CLI

A imagem traz o binário `airflow` em Rust:

```bash
docker compose -p airflow-rust -f compose.rust.yaml exec airflow-apiserver airflow version
docker compose -p airflow-rust -f compose.rust.yaml exec airflow-apiserver airflow dags list

# shell isolado (profile debug)
docker compose -p airflow-rust -f compose.rust.yaml run --rm airflow-cli airflow dags list
```

`version`, `config`, `db migrate`, `dags list`, `pools|connections|variables list`, `users create`,
`jobs check`, `scheduler`, `triggerer`, `dag-processor` e `celery worker` são nativos. Em um
checkout de desenvolvimento, subcomandos não portados são encaminhados para a CLI Python do stack
de referência; o stack empacotado implementa os comandos acima.

## Parar e limpar

```bash
docker compose -p airflow-rust -f compose.rust.yaml down      # mantém o volume do Postgres
docker compose -p airflow-rust -f compose.rust.yaml down -v   # apaga o banco e recomeça do zero
```

## Problemas comuns

- **Porta 8080 ocupada** — é o stack de referência; pare-o antes (projeto `airflow-original`).
- **Serviço unhealthy** — veja
  `docker compose -p airflow-rust -f compose.rust.yaml logs <serviço>`; o api-server só sobe depois
  que o `airflow-init` termina.
- **Variables/connections falham ao gravar** — `FERNET_KEY` vazio ou inválido no `.env`.
- **O primeiro `up` demora** — é o build release dos binários Rust.
- **Permissão negada em `dags/`/`logs/` (Linux)** — ajuste `AIRFLOW_UID` no `.env` para `id -u`.

## Desenvolvimento

O port é verificado por replay e goldens contra o Apache Airflow 3.4.0 congelado (tag 3.4.0). Um
gate completo precisa do stack de referência na porta 8080 (projeto compose `airflow-original`) e
do `.venv` do repositório (o ambiente Python 3.4.0 usado pelos scripts):

```bash
sh harness/all.sh            # 73 goldens; cada harness reseta o DB
sh harness/all.sh --replay   # também os corpora HTTP e CLI gravados (lento)
```

Cada crate tem a sua suíte. Não existe um Cargo workspace na raiz: rode `cargo test` no diretório
do crate, por exemplo:

```bash
cd rust/auth && cargo test
```

Estado e decisões: [`rust/MAP.md`](rust/MAP.md) e [`rust/DECISIONS.md`](rust/DECISIONS.md).

## Arquivos do compose

Quatro arquivos; o `compose.rust.yaml` é o que você roda.

### `docker-compose.yaml`

O compose quickstart do Apache Airflow 3.4.0, sem modificações. É o stack de referência com o qual
o port é comparado e roda como projeto `airflow-original`:

```bash
docker compose -p airflow-original -f docker-compose.yaml up -d
```

### `compose.rust.yaml`

O stack Rust. Os mesmos serviços, portas, volumes e ambiente Airflow do stack de referência, com
healthchecks equivalentes; todo serviço de longa duração é um binário Rust e o Python fica só no
parsing de DAGs e na execução de tasks. É o stack que você roda:

```bash
docker compose -p airflow-rust -f compose.rust.yaml up -d --build
```

### `compose.harness.yaml`

Overlay do stack de referência usado pelo harness de paridade. Publica o Postgres em
`127.0.0.1:${AIRFLOW_DB_PORT:-15432}` e o Redis em `127.0.0.1:${AIRFLOW_REDIS_PORT:-16379}` para
que os binários Rust no host alcancem os dois; o bind em loopback mantém as credenciais de
desenvolvimento fora da LAN:

```bash
docker compose -p airflow-original -f docker-compose.yaml -f compose.harness.yaml up -d
```

### `compose.execution.yaml`

Overlay do stack de referência que aponta o worker Celery Python para a Execution API nativa em
Rust no host (`host.docker.internal:18093`). O `harness/execution/run.sh` usa esse arquivo:

```bash
docker compose -p airflow-original -f docker-compose.yaml -f compose.harness.yaml \
  -f compose.execution.yaml up -d airflow-worker
```

## Segredos de desenvolvimento

Os fixtures gravados em `rust/app-cases/`, `rust/inputs/` e `harness/`, e os scripts de harness,
usam o segredo de desenvolvimento `rust-airflow-dev-jwt-secret-1f4b8c2e` para assinar os JWTs. É um
valor público, usado só para replay e testes: **nunca use esse valor em um deployment**. O stack
empacotado exige `AIRFLOW__API_AUTH__JWT_SECRET` no `.env`.

## Licença

Apache License 2.0. Esta é uma implementação independente que reutiliza partes derivadas do Apache
Airflow 3.4.0; os arquivos copiados mantêm os cabeçalhos originais. Veja [`LICENSE`](LICENSE) e
[`NOTICE`](NOTICE) para a atribuição completa.
