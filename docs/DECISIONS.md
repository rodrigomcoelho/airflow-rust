# Decisões de arquitetura — rust-airflow

Source of truth do port. Uma decisão mudada ganha um ADR novo que supersede o antigo; números nunca
são reaproveitados. Nada aqui é `accepted` sem aprovação explícita dos mantenedores do projeto.

Referência congelada: `reference/airflow` @ `d598b0dce41b5718769a4162c76da183246ab84b` (tag `3.4.1`).

---

## ADR-001: Compose próprio para o stack Rust

Status: accepted (2026-11-19)
Context: `compose.reference.yaml` da raiz é o stack de referência (CeleryExecutor, postgres:16,
redis:7.2-bookworm, 7 serviços, 8080/5555, healthchecks em `/api/v2/monitor/health`,
`airflow jobs check --job-type …`, `celery … inspect ping`). Ele também é a fixture que o harness
sobe (`docker compose -p airflow-original`).
Decision: manter o `compose.reference.yaml` intocado como referência e publicar o
`docker-compose.yaml` com os mesmos serviços, portas, env, volumes e healthchecks *equivalentes*
(o ping do worker vira o healthcheck equivalente do worker Rust). O refactor de compose renomeou o
antigo `docker-compose.yaml` para `compose.reference.yaml` e o antigo `compose.rust.yaml` para
`docker-compose.yaml`.
Consequences: os dois stacks rodam lado a lado; o original é fallback até o lift; qualquer diferença
de healthcheck é decisão registrada, não acidente.

## ADR-002: Mesmo schema PostgreSQL e mesmas migrações

Status: superseded by ADR-020 (2026-11-19)
Context: stack em execução tem 75 tabelas em `public` (inclui 11 `ab_*` do FAB) e
`alembic_version.version_num = b4f1a7d2c903`. Um `airflow db migrate` isolado cria 73 tabelas em
1,85 s (medido, exit 0); o stack completo chega a 75 — 2 tabelas aparecem depois (a identificar no
research `postgres-schema`). Ferramentas, plugins e o dump normalizado leem esse schema.
Decision: replicar o schema e a cadeia Alembic do 3.4.0; o binário Rust aplica migrações que deixam
`alembic_version` no mesmo head e o schema byte-equivalente ao dump `--schema-only` (107 KB, restore
em 0,31 s).
Consequences: SQL escrito à mão em `sqlx` (não ORM); um teste de paridade de schema no `gate`;
migração futura do upstream é diff de schema, não reescrita.

## ADR-003: API v2 e auth com a mesma superfície

Status: accepted (2026-11-19)
Context: `GET /openapi.json` da instância 3.4.0 declara OpenAPI 3.1.0, `info.version = "2"`,
**94 paths / 134 operações** (assets, backfills, dagBundles, dags, dagRuns, taskInstances,
xcomEntries, logs, pools, variables, connections, jobs, monitor/health, version, auth/login).
`RESERVED_URL_PREFIXES = ["/api/v2", "/ui", "/execution", "/auth", "/pluginsv2"]`
(`airflow-core/src/airflow/api_fastapi/app.py:68`).
Decision: portar a superfície a partir do OpenAPI gravado da instância 3.4.0, não de
memória; FAB equivalente (login por sessão, JWT, roles/permissões `ab_*`); mesma forma de erro.
Consequences: o OpenAPI da instância é o contrato; toda rota portada tem caso HTTP gravado.

## ADR-004: Manter `airflow.sdk` e o Execution API `/execution/`

Status: accepted (2026-11-19)
Context: autores de DAG escrevem `from airflow.sdk import DAG` e o worker executa via Execution API
(`airflow-core/src/airflow/api_fastapi/app.py:146-148` monta `create_task_execution_api_app` em
`/execution`). O compose aponta `AIRFLOW__CORE__EXECUTION_API_SERVER_URL` para
`http://airflow-apiserver:8080/execution/`. O Task SDK tem o cliente real em
`task-sdk/src/airflow/sdk/api/client.py`.
Decision: manter os dois contratos; só o dag-processor e o worker embutem CPython (import/parse de
DAG em Python e execução de operadores Python), como o original.
Consequences: DAGs e providers existentes continuam válidos; a superfície `/execution/` é derivada
do código (`execution_api/routes/*`), não do OpenAPI (que não é exposto: `/execution/openapi.json` → 404).
O cliente 3.4.0 **envia** `airflow-api-version: 2026-10-30` (= head, `task-sdk/src/airflow/sdk/api/client.py:1296`)
e `correlation-id` uuid7 por request (`client.py:232`), e lê `Content-Range` em listas (`client.py:633`);
como não há cluster misto, só a versão head precisa ser servida.

## ADR-005: Coordinators nativos ficam fora da v1

Status: accepted (2026-11-19)
Context: 3.4.0 traz coordinators de linguagem nativa — `task-sdk/src/airflow/sdk/coordinators/
{executable,java,node}/` ("Coordinators that bridge the Airflow worker and non-Python language
runtimes") e as configs `[sdk] coordinators`, `[sdk] queue_to_coordinator`,
`[sdk] dag_bundle_to_coordinator` (`airflow.cfg` gerado, linhas 1922-2006). Isto é o caminho
*oficial* para um runtime Rust, e reduziria o port: o bundle Rust entrega metadados e executa o
handler, sem CPython.
Decision: v1 não usa coordinator; o contrato do compose (DAG Python em `dags/`, Task SDK) é o alvo.
O protocolo de coordinator vira o caminho designado para a fase 2 do produto (DAGs nativos em Rust),
com ADR próprio quando for aberto.
Consequences: v1 aceita embutir CPython; a fase 2 pode eliminar o parser Python sem tocar no resto.

## ADR-006: Redis com protocolo kombu/Celery compatível

Status: accepted (2026-11-19)
Context: `celery … inspect ping` responde `celery@<host>: OK` com fila `default`
(exchange `default`, type `direct`, routing_key `default`, durable). Nome do app:
`airflow.providers.celery.executors.celery_executor.app`.
Decision: o worker Rust fala o protocolo que o stack e os healthchecks enxergam (mesma fila,
exchange e formato de mensagem); sem cluster misto Python/Rust na v1.
Consequences: `celery inspect ping` continua sendo prova de vida; o broker é Redis 7.2, sem
substituição por fila própria.

## ADR-007: Subconjunto de scheduling da v1

Status: accepted (2026-11-19)
Context: o corpus de parsing são 121 DAGs de exemplo (`LOAD_EXAMPLES=true`, medido no banco).
Decision: dentro da v1: cron/timetable, catchup, retries, pools, queues, `max_active_*`,
`depends_on_past`, trigger rules básicas, deferrable/triggerer. Fora da v1 (ADR para entrar):
assets/asset-scheduling, backfill, HITL, teams/multi-tenant, partitioned assets, deadlines.
Consequences: o DAG canário usa os quatro caminhos (Bash, XCom, retry, deferrable); o resto é
`open` no `MAP.md`.

## ADR-008: Barra de equivalência

Status: accepted (2026-11-19)
Context: `app record` separa ruído em `values`/`order`/`lines`. Airflow tem timestamps, UUIDs e
ordem de dicionário em quase toda resposta.
Decision: HTTP, CLI (stdout/stderr/exit) e dump PostgreSQL comparados **sem tolerância numérica**;
normalização só por `--normalize` nomeado (timestamps, uuids, key-order) aprovado caso a caso na
revisão de design; efeitos externos gravados com `--effects http,smtp`.
Consequences: `order`/`lines` nunca entram em silêncio; cada wildcard tem responsável e data.

## ADR-009: Providers da v1

Status: accepted (2026-11-19)
Context: o compose usa quatro providers (celery, fab, postgres) + Redis como broker.
Decision: core, fab, celery, postgres. Redis só broker. Qualquer outro provider exige ADR.
Consequences: `LOAD_EXAMPLES=true` traz DAGs que importam providers fora do conjunto; eles viram
`import_error` — igual ao original sem o provider instalado. Decidir se instalamos os providers
Python no dag-processor embutido (Q8 da revisão de design).

## ADR-010: UI = assets do 3.4.0

Status: accepted (2026-11-19)
Context: `airflow/ui/dist` existe no container e é servida em `/ui`; `api_fastapi` serve `openapi.json`.
Decision: v1 serve os mesmos assets; UI nova é decisão separada.
Consequences: nenhum React escrito na v1; os assets entram como dados versionados com LICENSE/NOTICE.

## ADR-011: DAG bundles só filesystem local

Status: accepted (2026-11-19)
Context: `LocalDagBundle` é o default (`airflow-core/src/airflow/dag_processing/bundles/local.py:26-40`);
`dag_bundle` no banco guarda nome/versão. Git e outros exigem ADR.
Decision: só bundle local na v1.
Consequences: `dag_bundle_config_list` aceita a entrada local; bundle remoto é erro claro.

## ADR-012: Config e secrets idênticos

Status: accepted (2026-11-19)
Context: precedência `airflow.cfg` + `AIRFLOW__SECAO__CHAVE`; `AIRFLOW_CONFIG=/opt/airflow/config/airflow.cfg`;
Fernet para connections/variables; `airflow config list` gera o cfg default (o init depende disso:
`/entrypoint airflow config list >/dev/null`).
Decision: mesmas chaves, mesma precedência, mesmo formato de saída de `config list`, mesma
criptografia Fernet. Backend default de connections/variables = metadata DB.
Consequences: `config list` é caso de CLI gravado; divergência de chave é bug.

Evidence (verificado 2026-11-19, corrige a descrição acima): a ordem real é **env →
`airflow.cfg` → `key_cmd` → secrets backend → defaults → provider fallback**
(`shared/configuration/src/airflow_shared/configuration/parser.py:304-324`), e não
"defaults → cfg → env". Env é relido a **cada** `get()`; cfg e defaults congelam no import
(`parser.py:43-44`). `airflow config list` **esconde os valores por default** (toda linha sai como
`# key = `); `--show-values` descomenta. `getboolean` aceita só `t/true/1` e `f/false/0` — rejeita
`yes/no/on/off`. `get-value` de chave inexistente loga em **stdout** e sai com **0**. `airflow
version` é a única subcomando que **não** cria o cfg (`__main__.py:54-60`). Detalhe em
`docs/research/config-precedence.md`.

## ADR-013: Alvos

Status: accepted (2026-11-19)
Context: compose roda imagem Linux; dev é macOS arm64.
Decision: Linux x86_64 em container (alvo de aceite) e macOS arm64 (dev). Sem Windows nativo.
Consequences: CI constrói a imagem; testes de paridade de schema rodam no container.

## ADR-014: Checkpoints

Status: accepted (2026-11-19)
Context: daemons (scheduler, dag-processor, triggerer, worker) mudam estado assíncrono e são caros de provar.
Decision: parar a cada fase e antes de qualquer daemon; commits atômicos só nesses pontos.
Consequences: `MAP.md` atualizado em cada parada.

## ADR-015: Dependências sem crate

Status: accepted (2026-11-19)
Context: a análise automática marcou `fastapi`/`starlette`/`flask` com `fit: none` e 93 deps com
`fit: unknown` (soma dos 4 pacotes), incluindo `sqlalchemy` (37 units), `pydantic` (24), `alembic`, `cadwyn`,
`kombu`, `croniter`, `itsdangerous`, `jwt`, `structlog`.
Decision: `axum` + `tower` + `hyper` sobre `tokio` para HTTP; `sqlx` com SQL explícito (sem ORM) e
pool tokio; `serde` para JSON com validação escrita à mão para casar `{"detail": …}` e os 422 do
pydantic; `jsonwebtoken` (HS512) para JWT e `fernet` — ou AES-128-CBC + HMAC-SHA256 com
`aes`/`hmac`/`base64` — para Fernet; `thiserror` nas libs, `anyhow` só no binário;
`#![deny(unsafe_code)]` por crate; `cron` + parser próprio de 6 campos. Sem ORM. Nenhuma dessas escolhas entra em código antes
do research correspondente em `docs/research/`.
Consequences: validação e erros de `pydantic` não são replicáveis de graça — cada formato de erro
que o cliente vê vira caso gravado.

## ADR-016: Fluxo do port neste repo

Status: accepted (2026-11-19)
Context: a análise automática do código original devolveu **uma única peça tangled de 118 343 LOC
(54 units)** na fase 1. `bridge` (PyO3) não se aplica a um processo: não há função pura a
chamar do Python para o Rust com valor.
Decision: seguir o fluxo de port com `app record`/`app replay` como prova, `app front-door` sobre o
binário Rust, e "units" definidas pelo **contrato observável** (comando CLI, rota HTTP, tabela,
worker), não pelas units da análise automática. `bridge`/`diff`/`gate` por unit continuam valendo
para funções puras que apareçam (ex.: parser de cron, normalização de datas, serialização de DAG).
Consequences: a barra de pronto é `app replay` 100% + `gate` das units puras; `--force` não é usado.

## ADR-017: Nada de `std::process::Command` para o fallback depois do lift

Status: accepted (2026-11-19)
Context: o fallback do front door executa o original. Isso é dívida de runtime, não arquitetura.
Decision: o fallback é temporário e mensurável (fallback rate no `MAP.md`); `app lift` só roda com
fallback 0.
Consequences: cada fase reduz o número; nenhuma rota "fica para sempre" no original.

## ADR-018: Objetivo de recurso e velocidade, medido depois da equivalência

Status: accepted (2026-11-19)
Context: o objetivo declarado do port é gastar menos recurso e ser mais rápido que o original, mas
o critério de aceite da v1 continua sendo equivalência de comportamento. `bench` só entra depois de
`diff`/`gate`; o gargalo do Airflow é scheduling e banco, não CPU.
Decision: medir, no mesmo host e com o mesmo DAG canário: RSS de pico e em repouso por daemon
(api-server, scheduler, dag-processor, worker, triggerer), CPU média, latência de scheduling
(run criado → task `queued`), latência de fila (queued → running) e throughput do canário. Baseline
= stack original em `airflow-original`. Nenhuma otimização entra antes de o comportamento estar
equivalente; toda otimização posterior exige `app replay` verde.
Consequences: os números viram uma seção fixa no `MAP.md` a cada checkpoint; "mais rápido" nunca
justifica divergência de comportamento.

## ADR-019: Parsing de DAG em Python é imutável

Status: accepted (2026-11-19)
Context: o Airflow é uma ferramenta criada para renderizar e parsear DAGs em Python, e o projeto
precisa continuar rodando as DAGs existentes sem alteração. O CPython embutido é parte do
contrato, não uma dívida a ser removida.
Decision: dag-processor importa DAGs Python com CPython e o worker executa operadores Python com
CPython, no 3.4.0 e depois do lift. Nenhuma fase futura substitui o parser Python por um formato
próprio; o coordinator nativo (ADR-005) é um modo adicional para DAGs nativas, nunca um caminho de
migração obrigatório.
Consequences: "pure Rust app" neste repo significa "sem fallback para o processo Python do Airflow",
não "sem CPython". `app lift` remove o fallback do stack original; não remove o interpretador que
roda DAGs e tasks do usuário.

## ADR-020: O golden do schema é o caminho ORM (`db migrate`), não a cadeia Alembic

Status: accepted (2026-11-19) — supersede ADR-002
Context: verificado em `airflow-core/src/airflow/utils/db.py:712,719` — o `airflow db migrate`
default faz `Base.metadata.create_all(engine)` e depois `command.stamp(config, "head")`; ele **não
reproduz** as 150 revisões. Com `--use-migration-files` ele replaya 152 upgrades e produz um schema
**diferente** (sem `session`, com `_xcom_archive` extra e `pgcrypto` extra). O stack vivo tem 75
tabelas; as 2 além das 73 do caminho default são `celery_taskmeta`/`celery_tasksetmeta`, criadas
preguiçosamente pelo `DatabaseBackend` do celery no primeiro resultado gravado — habilitado pelo
`AIRFLOW__CELERY__RESULT_BACKEND=db+postgresql` do compose. Detalhe completo em
`docs/research/postgres-schema.md` (75 tabelas, 540 colunas, 75 PK, 35 UQ, 77 FK, 4 CHECK, 32
sequences, zero enums nativos, 89 `timestamptz` + 7 `timestamp` naive, UUIDs v7 gerados no cliente).
Decision: o golden é o schema do caminho default (o do stack vivo) + as linhas de seed que o stack
cria. O `db migrate` do Rust cria esse schema diretamente e grava `alembic_version` =
`b4f1a7d2c903` e `alembic_version_fab` = `02ca36b0235b`. O teste de paridade compara
`pg_dump --schema-only --no-owner --no-privileges` normalizado contra um golden congelado. O worker
Rust grava `celery_taskmeta`/`celery_tasksetmeta` quando o result backend é `db+postgresql`, senão o
dump pós-canário diverge. `--use-migration-files` e a cadeia Alembic completa ficam fora da v1
(exigem ADR).
Consequences: não se replaya revisão nenhuma; a ordem de colunas de 28 tabelas, os predicados de
índice parcial, as FKs `NOT VALID` e os nomes legados `dataset_*` fazem parte do golden e são
copiados como estão. Um `db migrate` no Rust é idempotente e não apaga dados.

## ADR-021: Harness de prova em duas camadas

Status: accepted (2026-11-19)
Context: medido — `db migrate` do zero custa 1,85 s e deixa 73 tabelas; restaurar um dump custa
0,31 s; o stack é stateful (daemons criam linhas de `job`, o result backend cria as 2 tabelas do
celery, a UI/API mudam `dag_run`/`task_instance`). O `airflow-init` do compose já produz o estado
inicial canônico (schema + admin + pools/connections default).
Decision: (a) `--db-reset` por **seed** — dump de um stack recém-inicializado, restaurado por caso,
nunca `db migrate` por caso; (b) CLI gravada via `docker compose -p airflow-original exec -T
airflow-apiserver airflow …`, HTTP em `--port 8080`; (c) corpus curado em `harness/fixtures/rust/inputs/http.jsonl`
(OpenAPI + caminhos de erro + traps), nunca varredura de docs; (d) duas camadas — leitura
(HTTP+CLI, sem assíncrono) e canário (`--pace` + `--db-dump` ordenado/normalizado); (e) `app replay`
tem que dar 100% no original antes do front door.
Consequences: custo por caso fica dominado pelo replay, não pelo banco; qualquer caso instável aparece
como `values`/`order`/`lines` e volta para decisão, nunca é normalizado em silêncio.

## ADR-022: UI nova em Dioxus é projeto separado

Status: accepted (2026-11-19)
Context: a UI do 3.4.0 é uma aplicação React 19.3.1 + Vite 8.3.5 com **1 059 arquivos e 119 776 LOC**
de TS/TSX, entregue como `dist` de **24 MB / 509 arquivos** e servida pelo api-server em `/ui`
(medido no container). Ela é um *cliente* de `/api/v2`: 91 literais de rota distintos nos assets.
`/pluginsv2` monta um app Flask via WSGI (`core_api/app.py:267`) — contrato à parte, não React.
Reescrever a UI não reduz recurso do servidor: os assets são estáticos e quem os serve já é o
api-server Rust; o ganho de CPU/RSS está nos daemons, não no browser.
Decision: a v1 entrega os assets do 3.4.0 (ADR-010) e não constrói UI. Uma UI em Dioxus, se você
quiser, é projeto próprio, com ADR próprio e barra própria (paridade tela a tela, mesmas chamadas
`/api/v2`, mesmos fluxos de auth, a11y), iniciado só depois do lift. Sem Node no runtime nem no CI
da v1: o `dist` é artefato pré-construído, versionado com LICENSE/NOTICE.
Consequences: a UI continua sendo prova (e não risco) da API portada; se a UI for reescrita, o
critério de aceite continua sendo a API, nunca a aparência.

### ADR-021 — resultados e correções (2026-11-19)

- Medido: `harness/fixtures/rust/app-cases` (HTTP) **327/327** e `harness/cli/rust/app-cases` (CLI) **183/183** no
  original, inclusive depois de `scripts/db-reset.sh` (0,86 s, idempotente 3×). Os 289 casos de trap
  gerados pelo recorder são todos `GET` — o corpus HTTP é somente leitura.
- **Um repositório guarda um modo só**: o manifesto dos casos em `harness/fixtures/rust/app-cases/` fixa `run` + `http.port`,
  e um segundo `record` no mesmo root reinterpreta os `--inputs` no modo salvo (falhou com
  `missing field path`). Por isso o conjunto de CLI vive em `harness/cli/`, com o próprio
  `harness/fixtures/rust/app-cases` e um wrapper de uma linha.
- `scripts/db-reset.sh` precisa de `alter database airflow with allow_connections false` antes do
  drop: os daemons reconectam em milissegundos e o `drop` perde a corrida.
- Normalizadores aprovados: `timestamps`, `uuids` e `parse-duration`
  (`"last_parse_duration":[0-9.eE+-]+`). Os dois primeiros são ruído por definição; o terceiro é o
  tempo de parsing, que muda a cada run e muda de novo no Rust.
- Fora do corpus, com razão: `/api/v2/jobs` e `/api/v2/dagWarnings` são **snapshots de liveness**
  (mudam com o ciclo de vida dos daemons e com o parser), não contrato estável. O que importa deles
  já está coberto por `/api/v2/monitor/health`, `airflow jobs check` (exit 0/1) e o dump do banco.

## ADR-023: Layout do workspace

Status: accepted (2026-11-19)
Context: o workspace tem um crate por unit e um crate para o binário que possui o entrypoint, e o
ADR-016 já decidiu que as units são definidas por contrato, não pela análise automática. Não há
`bridge`: nenhuma unit é chamada de Python.
Decision: `crates/airflow-api-server` é o binário (api-server; depois o CLI `airflow` e os daemons
como subcomandos). Cada unit é uma lib pura em `crates/airflow-<unit>` com `gate` próprio; o que é
compartilhado (config, erros, schema, tipagem de domínio) fica nos crates de base, como
`crates/airflow-config` e `crates/airflow-db`. Sem `cdylib`, sem bindings, sem shadow;
`crates/airflow-api-server` chama `port` diretamente. O plano original reservava `rust/app` e
`rust/units/<unit>`; o refactor do Cargo workspace levou os crates para `crates/` sem mudar a
decisão.
Consequences: `app wire` liga cada unit ao front door e derruba o fallback dela; o `MAP.md` lista as
units por caminho de crate.

## ADR-024: `gate` cobre o estático; `app replay` cobre o comportamento em unit de processo

Status: accepted (2026-11-19)
Context: o `gate` foi desenhado para units bridged: ele exige um módulo de extensão
(`target/release/lib*.so` com `PyInit_*`) e casos gravados por `record`/`diff`. A unit `version` não
tem função Python a chamar — é uma rota HTTP —, então os checks `build` e `behavior` do gate falham
por construção, enquanto fmt, clippy, cargo test, unsafe e panics passam.
Decision: em unit de processo (rota, comando, tabela), o pronto é: `gate` nos checks estáticos +
`app replay` 100 % no front door + fallback rate menor que antes. `--skip-gate` no `app wire` só é
usado com essa justificativa registrada aqui. Units puras (parser de cron, normalização de datas,
serialização) seguem o fluxo integral `record`/`diff`/`gate`.
Consequences: nenhum comportamento fica sem prova — a prova é o replay do contrato, não o diff de
uma função. Se o gate ganhar suporte a unit de processo, este ADR é substituído.

## ADR-025: Overlay de harness para expor Postgres/Redis ao processo Rust

Status: accepted (2026-11-19)
Context: o stack de referência não publica portas de `postgres` nem `redis` no host (só `expose`),
e o front door roda na máquina, fora da rede do compose. Editar `compose.reference.yaml` violaria
ADR-001.
Decision: `compose.harness.yaml` sobrepõe apenas `postgres: 15432->5432` e `redis: 16379->6379`,
usado por `scripts/*.sh` (`-f compose.reference.yaml -f compose.harness.yaml`). O DSN default do
`crates/airflow-db` aponta para `localhost:15432`; `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` continua vencendo,
com o sufixo `+psycopg` removido.
Consequences: o processo Rust fala com o mesmo banco que os daemons, sem tocar no compose de
referência. Recriar `postgres` troca o hostname do container — por isso `hostname` é normalizado no
corpus.

## ADR-026: `db migrate` é provado pelo schema, não pelo texto de log

Status: accepted (2026-11-19)
Context: o `airflow db migrate` do original imprime 14 linhas, duas das quais são artefatos do
processo Python: um `py.warnings` do starlette (`filename=.../fastapi/middleware/wsgi.py linen=1`)
e o DSN com host `postgres` (nome do container). Nenhum dos dois é comportamento do port, e o
segundo é configuração de deployment.
Decision: a unit `db migrate` cria o schema golden (`crates/airflow-db/assets/schema.sql`, 75 tabelas) e
carimba `alembic_version = b4f1a7d2c903` / `alembic_version_fab = 02ca36b0235b`. A prova é
`scripts/check-schema-parity.sh` — banco scratch, `db migrate` do Rust, `pg_dump --schema-only`
comparado com o golden — mais os heads carimbados. O caso de CLI `db-migrate` foi retirado do
corpus por causa das duas linhas acima; o texto de log que o Rust emite é fiel ao original menos o
`py.warnings`.
Consequences: um banco criado pelo Rust é indistinguível do criado pelo original (75 tabelas, 193
objetos de índice, 77 FKs).

Upgrade note (2026-12-18): the 3.4.1 image ships FAB provider 3.12.0. Its `0002_3_12_0` migration adds `ab_user.token_generation integer DEFAULT 0 NOT NULL` and moves `alembic_version_fab` to `20f2f9e27083`; the golden schema includes the column.

Upgrade note (2026-12-22): a stamped database is now upgraded in place: the reference's own per-revision SQL (`crates/airflow-db/assets/upgrade.sql`, generated by `scripts/gen-db-upgrade-sql.py`) runs one revision per transaction under the original's `pg_advisory_lock(1)`, FAB provider migrations included, with 9 hand ports where the offline renderer differs from the online run. `harness/db/upgrade.sh` proves it A/B against the real `airflow db migrate` from several starting revisions; `docs/research/schema-migrations.md` classifies every revision that touches data or the catalog.

## ADR-027: Auth é verificada de verdade nas rotas nativas

Status: accepted (2026-11-19)
Context: só 3 das 134 operações de `/api/v2` são públicas; as demais exigem sessão/JWT do FAB
(`Authorization: Bearer` ou cookie `_token`). As rotas portadas até aqui (`config`, `dags`) passavam
porque os casos gravados levavam token — ou seja, sem auth o port responderia dados a qualquer um.
Decision: `crates/airflow-auth` verifica HS512 com `[api_auth] jwt_secret`, exige `exp`/`iat`, valida `aud`
(default `apache-airflow`, `[api_auth] jwt_audience`) e `iss` quando configurado. Toda rota nativa
autenticada chama `crate::auth::require`; ausência de token é **rejeição** (fail closed). Rotas
públicas: `/api/v2/version` e `/api/v2/monitor/health`.
Consequences: assinatura simétrica apenas — `jwt_private_key_path` (RS256) não está portado e o
stack não o usa. Um bug real foi pego pelo corpus: `let token = token(req)?` em `Option` fazia o
`require` devolver `None` (liberado) sem token; corrigido com `let-else` e teste de regressão.

## ADR-028: `file_token` é normalizado no corpus

Status: accepted (2026-11-19)
Context: `file_token` é `URLSafeSerializer(itsdangerous).dumps({"bundle_name","relative_fileloc"})`
assinado com `[api] secret_key` e **comprimido com zlib** pelo itsdangerous. O port gera um token
itsdangerous válido, mas sem compressão (o deserializador aceita os dois), então os bytes diferem.
Decision: o corpus normaliza `"file_token":"…"` com `--normalize file-token=…`. O contrato real — o
token volta em `PUT /api/v2/parseDagFile/{file_token}` — será provado quando essa rota for portada.
Consequences: nenhuma comparação de bytes de token; qualquer mudança de payload (bundle/relative
fileloc) continua visível porque o resto do JSON é comparado.

## ADR-029: Camada B é um harness scriptado com golden, não `app record`

Status: accepted (2026-11-19)
Context: o canário precisa de reset de banco, `--pace` longo e dump por request. Com
`app record --db-reset … --db-dump … --pace …` o recorder ficou parado antes do primeiro caso em
três tentativas (registro: `--db-reset true` funciona em segundos; com o script de reset, não). O
reset em si foi otimizado para **0,47 s** trocando drop+restore por
`CREATE DATABASE airflow TEMPLATE seed_template`, e mesmo assim o recorder não avançou.
Decision: a camada B é `harness/canary/run.sh`, que reseta, dispara o canário pela API, espera o
estado final e imprime um relatório normalizado comparável (`harness/canary/expected.txt`). O
`app record` continua sendo a prova da camada A (327 casos HTTP + 172 de CLI).
Consequences: a prova da execução é o estado final do banco + o relatório, não os corpos HTTP por
request. Um `run.sh <base-url> <token>` roda contra qualquer stack, então o mesmo golden vale para o
stack Rust. Se o recorder ganhar suporte a esse fluxo, este ADR é substituído.

## ADR-030: `seed_template` como mecanismo de reset

Status: accepted (2026-11-19)
Context: `drop database` + restore de 1,5 MB corre com os daemons, que reconectam em milissegundos e
inserem sua linha em `job` no meio do restore — falhou com `could not create unique index "job_pkey"`.
Decision: `scripts/make-seed.sh` constrói `seed_template` (dump restaurado uma vez);
`scripts/db-reset.sh` faz `terminate` + `drop` + `create database airflow template seed_template`.
É atômico, não tem janela de corrida e leva 0,47 s.
Consequences: o seed precisa ser regerado quando o schema ou o conjunto de DAGs muda
(`scripts/make-seed.sh`). O template não pode ter conexões ativas no momento da cópia.

## ADR-031: O `POST /dagRuns` cria as task instances não-mapeadas na hora

Status: accepted (2026-11-20)
Context: `create_dagrun` chama `verify_integrity`, que insere uma `task_instance` por task já no
POST (`serialization/definitions/dag.py:1503-1505`, `models/dagrun.py:2016-2084`). O scheduler
também chama `verify_integrity` quando a estrutura mudou, então pular a criação faria o run
funcionar mesmo assim — mas a resposta do POST sairia com `dag_versions: []`, diferente do original.
Decision: o port insere as TIs na mesma transação do `dag_run`, com as colunas de
`TI.insert_mapping` (`models/taskinstance.py:1394-1417`), na ordem de `task_dict` e com ids UUIDv7
monotônicos (o default da coluna). Tasks mapeadas não são expandidas: a expansão depende de upstreams
e o scheduler a faz quando o run começa.
Consequences: o response do POST bate campo a campo (provado pelo golden do canário, que imprime o
corpo do POST). O limite é DAGs com mapped tasks cuja expansão literal aconteceria na criação; o
scheduler ainda as expande, então o run executa, mas o `dag_versions`/a contagem do POST pode diferir.
Revisitar quando uma DAG com `expand(...)` entrar no corpus.

## ADR-032: `clearTaskInstances` cobre o caminho não-loop; loop/região responde 501

Status: accepted (2026-11-20)
Context: a rota (`routes/public/task_instances.py:1031-1345`) tem dois motores: o caminho comum
(`Dag.clear` + `clear_task_instances`) e o caminho loop-aware/mapeado, que depende de
`dynamic_region`, `LoopGateOperator` e escopos de clear. O caminho comum é o que a UI usa em DAGs
sem loops; o outro exige tabelas que nenhuma DAG do corpus produz.
Decision: implementar o caminho comum inteiro — seleção por run/janela/task/estado, relatives
upstream/downstream sob os mesmos filtros, dry-run, tentativa pendente limpa in-place
(`state` NULL/`up_for_retry`), demais estados arquivados com sucessor (UUIDv7, `try_number+1`,
`max_tries = anterior + retries`, config da task reaplicada, `priority_weight` da weight rule),
`dag_run` requeijado (`clear_number`, `queued_at`, carrier novo), note upsert/delete. `task_instance_ids`,
`task_group_id`, `whole_expansion_ids`, `run_on_latest_version` resolvido para true, e seleções com
`LoopGateOperator`/`region_index > -1` respondem 501 em vez de adivinhar.
Consequences: o golden do canário prova dry-run, sucessor com note, in-place com note vazio e o dump
das TIs. Ficam de fora, documentados: setups/teardowns automáticos (`dag.py:1313-1327`), clear de
toda a expansão mapeada (arquiva a expansão em vez de retry por índice), `_pin_versionless_tis_to_run_version`
para TIs irmãs, lock/re-seleção concorrente com o scheduler, e `AwareDatetime` estrito (datas sem
fuso são aceitas pelo parser do port). Revisitar quando uma DAG com `expand(...)`/loop/
setup-teardown entrar no corpus.

## ADR-033: O scheduler lê os fatos do DAG do `serialized_dag`; nada de sidecar Python

Status: accepted (2026-11-20)
Context: o scheduler 3.4.0 **não fala com o dag-processor**: ele lê `serialized_dag.data`,
`dag_version` e `dag` direto do banco (`jobs/scheduler_job_runner.py:3264-3452`,
`models/dagbag.py:195-240`). Havia três caminhos: (a) projetar `serialized_dag.data` em Rust,
(b) um sidecar Python com `airflow.serialization`, (c) o dag-processor gravar uma tabela derivada.
(b) põe CPython de volta no processo do scheduler e cria um segundo contrato de processo; (c) muda o
schema e colide com ADR-020. O dado já é o contrato congelado (está nos dumps e o `dags_write` já lê
`data->'dag'`).
Decision: (a). Um crate de projeção (`DagFacts`) lê `serialized_dag.data` e entrega ao scheduler só
o que ele consome: tasks/edges/trigger rules/deps, pool/queue/pool_slots/priority, retries e
`retry_delay`, timetable serializado, `max_active_*`, `catchup`, `dagrun_timeout`,
`allowed_run_types`, `fail_fast`, callbacks. O scheduler também **emite** o JWT do workload
(HS512, `scope=workload`, `sub=ti.id`, `task_id=external_executor_id`) — o ADR-027 só cobria
verificação — e é **produtor** do Redis/Celery (ADR-006 só cobria o consumo pelo worker).
Consequences: a onda 6 pode ser provada antes do dag-processor Rust (o dag-processor Python fica,
ADR-019). Escopo do primeiro scheduler (U5): `job` row + heartbeat, `_start_queued_dagruns`,
`update_state`/`_get_ready_tis`/`schedule_tis`, seção crítica (pool + advisory lock 2), publicação
Celery. Ficam para as unidades seguintes: criação de runs agendados (U6), pools/concorrência (U7),
retries/recuperação (U8) e higiene (U9). Fora do v1, com diff nomeado: assets, backfills,
deadlines, HITL, multi-team, loops/regiões e expansão de mapped tasks — e o scheduler segue
com o subconjunto portado, registrando avisos e mantendo o inventário em
`docs/FUNCTIONAL_GAPS_SCHEDULER.md`, em vez de recusar subir (correção 2026-12-22: ele nunca recusou). Prova: daemon
one-shot (`--num-runs`, `--only-idle`) + dump do banco, e o canário para o caminho manual.

## ADR-034: `PATCH` de DagRun e de TaskInstance cobre o caminho comum; região/loop responde 501

Status: accepted (2026-11-20)
Context: as duas rotas (`routes/public/dag_run.py` `patch_dag_run`, `routes/public/task_instances.py`
`patch_task_instance`) compartilham a maquinaria de regiões/loops (`dynamic_region`,
`LoopGateOperator`) e, no caso da TI, cascatas de upstream/downstream com `include_future`/`include_past`
que enumeram runs pelo timetable.
Decision: portar o caminho comum — `update_mask` por `model_fields_set`, nota (vazia apaga, valor
grava, `null` grava NULL), `DagRun.set_state` (queued/success/failed com as datas e o cascade de TIs
para `skipped`), seleção de TI por task/map_index, `set_state` com datas/colunas de retry, cascata
downstream via o mesmo mecanismo do `clear` (arquiva + sucessora, requeija o run) e nota em todas as
TIs da task. Qualquer coordenada de região, linha com região/loop, ou `include_future`/`include_past`
responde 501 em vez de adivinhar.
Consequences: o 404 de TI inexistente usa `{"detail":["..."]}` (o original levanta uma tupla); o
`ApiError` ganhou `NotFoundValue` para isso. Ficam de fora, documentados: isenção de setups/teardowns
no cascade do run, listeners/pokes, `include_future`/`include_past`, e a seleção regional. Prova:
seis casos de erro no corpus + PATCH de nota do run e da TI no golden do canário.

## ADR-035: CPython no worker é fronteira de processo, não PyO3 in-process

Status: accepted (2026-11-20)
Context: o supervisor do worker 3.4.0 é construído em fork/`posix_spawn`, process groups, passagem
de fd (`SCM_RIGHTS`), `prctl` e disposição de sinais (`task-sdk/.../supervisor.py:912-1012,
2482-2505,506-520`); embutir CPython no processo Rust exigiria reimplementar esse contrato ou
forkar um host com threads tokio. O 3.4.0 já trata o supervisor como reutilizável
(`coordinator.py:148-150`).
Decision: o worker nativo consome o Celery em Rust e mantém **um processo Python bridge por slot**
que executa `BaseExecutor.run_workload` (de `supervise_task` para baixo, verbatim). O triggerer v1
mantém o runner Python e porta apenas job lifecycle/assignment/pump. A leitura correta do ADR-004 é
"CPython na árvore de processos do worker".
Consequences: o protocolo supervisor↔task-runner, o schema migrator e o DTO da workload continuam
single-source em Python; o risco de fork no host Rust some. Ficam adiados, com diff nomeado:
`serve_logs` HTTP, `unacked`/visibility do kombu, `celery_taskmeta`, callbacks/connection-tests,
autoscale/gevent/flower/multi-team, `submit_event` nativo e shared streams.

## ADR-036: dag-processor nativo = pooler Python quente + manager Rust

Status: accepted (2026-11-20)
Context: o parse importa código do usuário (ADR-019) e a serialização é o contrato do
`serialized_dag`; executar um processo por parse custa ~1,4 s de import contra 0,04–0,15 s de parse,
e o intervalo de reparse é 30 s. PyO3 exigiria forkar um host tokio e reimplementar o contrato de
processo do `WatchedSubprocess`.
Decision: Rust é o manager (bundles, descoberta, fila, supervisão/timeouts, hash, versionamento,
`dag_code`, erros/warnings/stale, job row) e um **pooler Python quente por slot** faz `fork()` por
arquivo e devolve o resultado + `next_run` (o timetable fica em Python; há um timetable de plugin no
corpus). O binário roda dentro da imagem (não no host), pela dependência de interpretador e do
`/opt/airflow/dags`.
Consequences: U1–U3 são provados sem Python contra o seed; U4 sem o daemon; U5 é o único unit
sensível a tempo. Ficam adiados com diff nomeado: assets refs, callbacks, priority parsing, stale
bundle cleanup, inflation checker, multi-team, importers zip/YAML, statsd e `.pyc`/zip.

## ADR-037: O Execution API serve Variables e Connections com o mesmo modelo de segredos

Status: accepted (2026-11-20)
Context: o supervisor do worker busca `GET /execution/variables/*` e
`GET /execution/connections/{id}` e entrega o resultado ao processo da task
(`task-sdk/.../execution_time/supervisor.py:1520-1560,827`) — é o único caminho de `Variable.get`,
`BaseHook.get_connection` e dos providers. O reference consulta os secrets backends na ordem do
`DEFAULT_SECRETS_SEARCH_PATH` (env vars, depois metastore) e devolve o segredo **sem** mascarar,
diferente da API v2, que mascara.
Decision: `crates/airflow-execution` serve as duas famílias direto do metastore com Fernet
(`[core] fernet_key`, MultiFernet) — chaves, leitura, PUT (upsert por `key`, criptografando como
`Variable.set`) e DELETE para variáveis; leitura com `password`/`extra` decifrados para conexões.
Variáveis consultam `AIRFLOW_VAR_<KEY>` antes do banco; conexões ficam só no banco
(`shortcut:` no código, porque `AIRFLOW_CONN_*` exige o parser de URI com regras por dialeto).
Todo endpoint exceto `/run` passa a exigir token de escopo `execution` (o gate do
`require_auth`, `execution_api/security.py:214-237`); `/run` continua aceitando `workload`.
Consequences: `harness/execution/secrets.sh` compara os corpos byte a byte (chaves, prefixo,
paginação, 404, 403, segredo decifrado) e prova interop de escrita: o ciphertext de um lado é lido
pelo outro, com o mesmo `is_encrypted`, descrição e tamanho. Divergências nomeadas: o corpo de 422
continua o formato simples do port (não a lista de validação do FastAPI); `conn_type` vazio não
existe no schema; `SecretCache` (`[secrets] use_cache`) não é implementado; conexões por env var
ficam para quando um deployment definir uma.

## ADR-038: O parse child é o único Python do dag-processor, e o golden admite duas lacunas nomeadas

Status: accepted (2026-11-20)
Context: o parse importa o DAG (ADR-019) e a serialização é o contrato do `serialized_dag`; o
`next_dagrun*` depende do timetable, incluindo um timetable de plugin no corpus (ADR-036).
`scripts/dagproc_child.py` reproduz o `_parse_file` + `_serialize_dags` do reference e, numa segunda
rodada, o `DagModel.calculate_dagrun_date_fields` a partir do documento já gravado.
Decision: o golden do parse child é `harness/dagproc/parse.sh` (documentos) + `next-run.sh` (slots),
com três normalizações nomeadas: (a) `template_fields` de classes que fazem
`tuple({"python"}.union(...))` varia por `PYTHONHASHSEED` no próprio reference — ordenar; (b) os
params de `example_params_ui_tutorial` usam `datetime.now()` no import — mascarar datas; (c) o
`deadline` do `example_deadline_alert` é reescrito para UUIDs de `deadline_alert` pelo
`SerializedDagModel`, depois do parse child — comparar como placeholder (a reescrita é do manager).
`next_dagrun*` compara exato quando o slot não depende de `now` (29), dentro de um período para
delta/`*/1` (9), e nulo para os 84 asset/None.
Consequences: o manager Rust (U5) pode tratar o child como caixa: recebe `{data, warnings,
import_errors}` e depois `{next_dagrun*}`, sem entender timetable. O que falta antes do daemon é
U2 (hash/versionamento) e U3 (bundles/descoberta).

## ADR-039: O write de `dag`/`dag_tag` e o sync/descoberta de bundles são Rust; `.airflowignore` falha alto

Status: accepted (2026-11-20)
Context: com a projeção (U1) e o parse child (U4) prontos, faltava a escrita que faz o scheduler ver
um DAG novo: `DagModelOperation.add_dags`/`update_dags` (`collection.py:89-106,758-849`), o sync de
`dag_bundle` (`bundles/manager.py:346-453`) e a descoberta de arquivos
(`importers/base.py:327-378`, `dag_file.py:75-101`). O `is_paused` nasce de
`is_paused_upon_creation` do DAG ou de `[core] dags_are_paused_at_creation` e depois é estado do
deployment/UI — o reparse não pode revertê-lo.
Decision: `airflow-dagrow::write` faz o upsert de `dag` (todas as colunas de `update_dags`;
`is_paused` só no insert) e o set-diff de `dag_tag`; `airflow-bundle` faz o upsert/desativação de
`dag_bundle` (apagando `import_error` do bundle desativado) e o walk de arquivos com
sufixo/`__pycache__`/par `.py`-`.pyc`/sniff de conteúdo. Um `.airflowignore` presente **falha** com
`BundleError::IgnoreFile` em vez de ser ignorado (o deployment não tem nenhum; a semântica
gitignore/regexp do `pathspec` é um port à parte). Bundles não-locais são recusados (ADR-011) e
diretórios symlinkados não são seguidos.
Consequences: `harness/dagproc/write.sh` grava os 122 DAGs num DB recém-migrado e compara com o
golden (122/122 linhas, 233 tags), provando também que o reparse preserva `is_paused`;
`harness/dagproc/bundles.sh` compara os 4 bundles e a descoberta (71/71 + 7 arquivos sem DAG). Lacunas
nomeadas: `.airflowignore`, symlink de diretório, `asset_expression` sem ids, `deadline` do
`example_deadline_alert`, owner links e referências de assets.

## ADR-040: O `dag_hash` é o JSON canônico do Python, e o golden exclui 1 linha de deadline

Status: accepted (2026-11-20)
Context: `SerializedDagModel.hash` (`models/serialized_dag.py:376-410`) ordena chaves de dict,
ordena listas de strings (é o que estabiliza `template_fields` de classes que usam
`{"python"}.union(...)`), ordena listas de tasks por `__var.task_id`, remove `dag.fileloc` e
`dag.bundle_name` e tira o md5 de `json.dumps(sort_keys=True)`. O `json.dumps` do Python usa
`", "`/`": "` e `ensure_ascii=True`.
Decision: `airflow-daghash` reproduz exatamente essa forma canônica. A ordem é construída inserindo
as chaves já ordenadas e a remoção de `fileloc`/`bundle_name` usa `shift_remove` (o `remove` do
`IndexMap` é swap-remove e move a última chave para o buraco — o `dict.pop` do Python não).
Consequences: `crates/airflow-daghash/tests/golden.rs` bate **121/122** `dag_hash` do seed. A linha
`example_deadline_alert` fica de fora porque o próprio reference não a reproduz: o hash gravado foi
calculado antes de o manager reescrever o `deadline` para o UUID atual, então `SerializedDagModel.hash(data)`
no Python também diverge do valor do banco. O `dagstore` (U2) deve usar esta função para os três
ramos de versionamento.

## ADR-041: O write versionado de `serialized_dag`/`dag_version`/`dag_code` é Rust

Status: accepted (2026-11-20)
Context: com o hash (ADR-040) e o write de `dag` (ADR-039), faltava o que o daemon grava por arquivo:
`SerializedDagModel.write_dag` (`models/serialized_dag.py:609-821`), `DagVersion.write_dag`
(`models/dag_version.py:119-160`) e `DagCode.write_code` (`models/dagcode.py:95-129`). São três ramos
observáveis: hash igual (nada, a menos que o bundle tenha mudado), hash diferente sem TI apontando
para a versão (update in place) e hash diferente com TI (nova versão).
Decision: `airflow-serialized::write_dag` reproduz os três ramos, o gate de
`min_serialized_dag_update_interval` e o `FOR UPDATE NOWAIT` da versão (devolve `VersionLocked`
para o caller tentar de novo). Documentos cujo `dag.deadline` ainda é uma lista de definições são
recusados (`UnsupportedDeadline`) porque a reescrita para UUIDs de `deadline_alert` é do manager
(`serialized_dag.py:413-513`); uma lista de UUIDs (já reescrita) passa.
Consequences: `harness/dagproc/serialized.sh` grava os 122 documentos num DB recém-migrado (122
versões 1, hashes 121/122, 122 `dag_code`), prova a idempotência (segunda passada = 0 escritas), o
update in place (sem TI, versão continua 1) e a versão 2 (com TI pinada). Ficam em aberto:
`deadline_alert`, `import_error`, `dag_warning`, warning de `dag_id` duplicado e as referências de
assets.

## ADR-042: O manager do dag-processor é Rust e o loop converge no seed

Status: accepted (2026-11-20)
Context: com `dagrow` (U1), o hash (ADR-040), o write versionado (ADR-041) e os bundles (ADR-039),
faltava o loop que faz o dag-processor nativo: `job`/heartbeat, descoberta, fila, child de parse e
persistência (`manager.py:566-619,880-1004,1054-1108,1408-1419`).
Decision: `airflow-dagproc` insere o `DagProcessorJob`, mantém o heartbeat num task de 5 s (o batch
de parse leva ~40 s e o healthcheck corta em 30 s), sincroniza bundles, descobre via child
(`--discover`), parseia em lote (`--manifest`/`--out-dir`, um fork por arquivo dentro do container),
grava `dag`/`dag_tag`/`serialized_dag`/`dag_version`/`dag_code`, limpa/insere `import_error`, marca
stale o arquivo que sumiu e roda a segunda rodada (`--next-runs`) para `next_dagrun*`. O binário pode
rodar no host no harness (`RUST_DAGPROC_CHILD` + `RUST_DAGPROC_WORKDIR`/`_CHILD_WORK`) e dentro da
imagem em produção. `airflow dag-processor` delega para ele.
Consequences: `harness/dagproc/daemon.sh` para o dag-processor original, roda `--num-runs 1` sobre o
seed e compara antes/depois: **122 dags, 122 hashes, 122 versões, 122 `dag_code`, 0 diferenças** (só
`last_parsed_time`/`last_parse_duration` e o slot de timetables que dependem de `now` variam), com
`DagProcessorJob` em `success`. Ficam abertos: `min_file_process_interval` só em memória (reparsing
completo após restart), callbacks/priority parse (U6), `deadline_alert`, `dag_warning`, warning de
id duplicado e referências de assets.

## ADR-043: Import errors e DAG warnings são persistidos pelo daemon, com duas normalizações

Status: accepted (2026-11-20)
Context: `update_dag_parsing_results_in_db` grava `import_error` (upsert por bundle/filename +
limpeza do arquivo que parseou limpo, `collection.py:386-478`) e `dag_warning` (set-diff por
`(dag_id, warning_type)` com a mensagem atualizada, `collection.py:314-384`); o warning de
`dag_id` duplicado é calculado **antes** do write do arquivo, contra a linha existente
(`collection.py:660-668`). Os warnings de "runtime varying value" vêm do stability checker
(`processor.py:233,266-273`), não do `bag.dag_warnings`.
Decision: o parse child roda `check_dag_file_stability` e devolve os warnings no formato do
`processor.py`; o daemon faz `clear/import_errors`, `duplicate_warnings` (antes da transação) e
`replace_warnings` por DAG. `import_error` compara byte a byte (mesmo stacktrace do Python).
Consequences: `harness/dagproc/errors.sh` (arquivo com erro de sintaxe + arquivo duplicando
`canary`) bate **1 import_error com stacktrace idêntico e 3 warnings** (duplicado + 2 runtime
varying), e `harness/dagproc/daemon.sh` passa a comparar os warnings do seed (2, sem os "asset
conflict"). Normalizações nomeadas: a mensagem do duplicado cita o arquivo que foi parseado primeiro
(fila por mtime no reference, ordem de descoberta no port) e os warnings de "asset conflict" ficam
fora (dependem da ativação de assets, ainda adiada).

## ADR-044: O leeway do JWT é o `[api_auth] jwt_leeway` (10 s), não zero

Status: accepted (2026-11-20)
Context: o scheduler roda no container e o worker/Execution API podem rodar no host (harness) ou em
outro container; o relógio entre eles desvia alguns segundos. O reference valida `exp`, `iat` e `nbf`
com `leeway = [api_auth] jwt_leeway` (default 10, `auth/tokens.py:288,342`); a verificação nativa
usava zero para `nbf`/`iat` (e o default de 60 s do `jsonwebtoken` para `exp`), então um token de
workload recém-emitido podia ser recusado como "not valid yet" — o canário falhava de forma
intermitente com 401 em `/run`.
Decision: `verify_with` lê `jwt_leeway` (default 10) e aplica o mesmo valor a `exp` (via
`Validation::leeway`), `iat` e `nbf`; um `nbf`/`iat` até 10 s no futuro é aceito, acima disso é
recusado. A lógica de relógio é testada sem env (`validate_clock`).
Consequences: `harness/execution/run.sh` volta a bater o golden de forma estável com o scheduler no
container e a API no host. Efeito colateral desejado: `exp` passou a tolerar 10 s, não 60 s.

## ADR-045: O bridge do worker roda no namespace do worker em produção

Status: accepted (2026-11-20)
Context: o harness rodava o bridge com `docker compose run` (um container por task) porque o worker
nativo executava no host, fora da imagem. Em produção o worker já está na imagem e o filho da task
precisa do interpretador, do `dags` e do volume de logs *sem* docker-in-docker.
Decision: `RUST_WORKER_PYTHON=<interpreter>` faz o worker rodar
`<interpreter> -c worker_bridge.py` no próprio processo (mesmo namespace, mesmo env), com
`AIRFLOW__CORE__EXECUTION_API_SERVER_URL` apontando para a API corrente. Sem a variável, o caminho
de container do harness continua valendo. O worker também aceita `RUST_WORKER_NODENAME`
(`airflow celery worker -n`) e `RUST_WORKER_QUEUE` (`-q`).
Consequences: `harness/worker/local.sh` roda o canário inteiro com o bridge local (Python do
`.venv` no host, `AIRFLOW__CORE__DAGS_FOLDER` e o volume de logs) contra a Execution API nativa e
bate o golden, mascarando só `unixname` (o usuário do host em vez de `default` do container).
Pendências: concorrência > 1 (o worker processa uma task por vez) e `unacked`/visibility do kombu
(ADR-035, D2).

## ADR-046: O worker tem N slots, um task em voo por slot

Status: accepted (2026-11-20)
Context: o reference roda `worker_concurrency` (16) processos via prefork, com
`worker_prefetch_multiplier=1` e `task_acks_late`; um worker nativo de um slot transforma um DAG com
N tasks paralelas em execução serial.
Decision: `airflow-worker` sobe `RUST_WORKER_CONCURRENCY` (default 16) threads; cada slot tem a
própria conexão Redis, faz `BRPOP` e executa **uma** task por vez pelo bridge (prefetch 1), então a
task em voo por slot é a do reference. O pidbox e o nome do nó continuam únicos. A ordem de consumo
entre slots é a do Redis (`BRPOP`), equivalente ao `-O fair` para mensagens de mesmo tamanho.
Consequences: `harness/worker/concurrency.sh` prova com um DAG de 4 tasks de 2 s: 4 slots terminam em
~16 s e 1 slot em ~55 s (o custo por task é dominado pelo import do Python no host; por isso a
asserção é relativa, `parallel < serial * 0.6`). Pendências: fila `unacked`/visibility (D2), revoke
distribuído e pools gevent/eventlet.

## ADR-047: O intervalo de um run manual vem do timetable, quando o DAG tem um

Status: accepted (2026-11-20)
Context: `POST /dagRuns` com `logical_date` calcula o intervalo por
`timetable.infer_manual_data_interval(run_after=logical_date)` (`datamodels/dag_run.py:268-289`), não
pelo ponto. O port usava `(logical_date, logical_date)` sempre. No corpus não há
`CronDataIntervalTimetable`/`DeltaDataIntervalTimetable`: os 20 crons são `CronTriggerTimetable` e
os 7 deltas são `DeltaTriggerTimetable`, cujo `_interval`/hint é zero, então o intervalo do reference
*também* é o ponto — a divergência só aparece num timetable de data interval.
Decision: `create_run` usa `airflow_timetable::infer_manual_data_interval` quando há
`logical_date`; sem `logical_date`, o intervalo continua nulo (como o reference). `run_after`
default = agora.
Consequences: `harness/dags/manual-interval.sh` compara ao vivo (api-server original vs front door
nativo, mesma `logical_date`, apagando a linha entre os dois por causa do único
`(dag_id, logical_date)`) para `example_bash_operator`, `tutorial` e `canary`: os três batem. O caso
que a mudança realmente altera (data-interval) não existe no corpus e fica coberto pelos 123 casos do
`crates/airflow-timetable`. Pendência nomeada: um run manual **sem** `logical_date` usa
`manual__<run_after>` aqui e `manual__<run_after>_<random>` no reference
(`models/dagrun.py:965-978`).

## ADR-048: `POST /execution/dag-runs` cria o run operator-triggered como o reference

Status: accepted (2026-11-20)
Context: `TriggerDagRunOperator` chama `POST /execution/dag-runs/{dag}/{run}`
(`execution_api/routes/dag_runs.py:85-175`) que delega a `api/common/trigger_dag.py`. O run tem
`run_type=operator_triggered`, `triggered_by=OPERATOR`, `run_after` do body (ou agora), intervalo
`infer_manual_data_interval(run_after)` **só quando há `logical_date`**, `conf or {}`, a nota do body,
`triggering_user_name` herdado do run da TI do token e a versão corrente fixada
(`created_dag_version_id`, via `DagRun._create`; a nota anterior dizia NULL — estava errada). Sem
`logical_date`, o intervalo fica nulo.
Decision: `airflow-execution::trigger` reproduz as validações e o insert; as TIs vêm de
`airflow_dags::create_task_instances` (agora `pub`). `ExecutionError::Refused` carrega o detalhe
`{reason, message}` dos 400. `reset_dag_run` é aceito e ignorado (a rota não o usa).
Consequences: `harness/execution/trigger.sh` compara reference e nativo (204, linha do run com 9
TIs, e os cinco erros — duplicado, dag inexistente, run id inválido, `partition_key` em DAG não
particionado e token `workload`, todos byte a byte). O `(dag_id, logical_date)` único obriga os dois
lados a rodarem em sequência, apagando a linha entre eles. Ficam abertos: `has_import_errors` (precisa
de um fixture quebrado), `InvalidPartitionKeyError` de data de partição (o `resolve_partition_date` do
timetable não está no port) e params do DAG no `conf`.

## ADR-049: O task state store é o backend metastore, com o prefixo `/store/ti`

Status: accepted (2026-11-20)
Context: o SDK usa `client.task_state_store` (`task-sdk/.../api/client.py:794-825`) que chama
`/execution/store/ti/{ti_id}/{key}` (e `DELETE .../store/ti/{ti_id}`), não
`/task-instances/{id}/...` como o arquivo de rotas sugere; o router é incluído com
`prefix="/store/ti"` (`execution_api/routes/__init__.py:67`). O backend default é o metastore
(`state/metastore.py:246-320`), tabela `task_state_store` com escopo
`(dag_run_id, task_id, region_id, region_index, key)` e `value` = `json.dumps(body.value)`.
Decision: `airflow-execution::state_store` implementa as quatro rotas no prefixo `/store/ti` com
`ti:self` e escopo da tentativa (404 quando a TI não está no working set), upsert por
`(dag_run_id, task_id, region_id, region_index, key)`, `expires_at` opcional e `value` no texto do
`json.dumps` (via `airflow-daghash::python_json`) para o dump bater. `value: null` é 422; a leitura
não filtra `expires_at` (o reference só limpa no `cleanup`).
Consequences: `harness/execution/state-store.sh` prova interop (PUT num lado, GET no outro), o texto
armazenado, `expires_at`, o 404 de chave e de escopo, o 403 de `ti:self` e o DELETE/clear. Ficam
abertos: o backend configurável (`state_store_backend`), `cleanup` de expirados, asset state store e
`all_map_indices`.

## ADR-050: O asset state store reusa as rotas do metastore e atribui o escritor

Status: accepted (2026-11-20)
Context: o SDK chama `/execution/store/asset/{by-name,by-uri}/...` (`execution_api/routes/__init__.py:69`,
`routes/asset_state_store.py:107-270`), tabela `asset_state_store` com PK `(asset_id, key)` e colunas
`last_updated_by_*` preenchidas a partir da TI do token (kind `task`) ou do asset watcher (kind
`watcher`, id zero). O asset precisa existir em `asset_active` (declarado por algum DAG).
Decision: `airflow-execution::asset_state_store` implementa GET/PUT/DELETE/clear por nome e por URI,
resolve o asset via `asset`+`asset_active` (404 `Asset with name='x' not found`), grava o valor como
`json.dumps` e a atribuição do escritor (`dag/run/task/map_index/region/try/task_instance_id`), com
upsert em `(asset_id, key)`. O watcher (sub zero) grava sem atribuição. `value: null` é 422.
Consequences: `harness/execution/asset-state-store.sh` prova interop nos dois sentidos, a atribuição
(`task|canary|asset_1|bash|-1|-1|0|true`), o texto armazenado, os 404 de chave/asset e o
DELETE/clear. Ficam abertos: o `expires_at` do body (a tabela não tem coluna; o reference o ignora no
metastore), a checagem de que a task está registrada no asset (TODO do próprio reference) e o asset
watcher nativo (o triggerer é Python/in-process).

## ADR-051: As buscas de asset do runtime são Rust, com o mesmo shape e as mesmas mensagens

Status: accepted (2026-11-21)
Context: o task runtime resolve `Asset` por nome/URI/alias em
`GET /execution/assets/{by-name,by-uri,by-alias}` (`execution_api/routes/assets.py:28-70`); o
`AssetResponse` do runtime tem só `name`, `uri`, `group` e `extra` (sem id/timestamps,
`datamodels/asset.py:27-33`), e o asset precisa estar em `asset_active` (declarado por um DAG).
Mensagens: `Asset with name <name> not found` e `Asset with URI <uri> not found` (sem aspas);
alias desconhecido expande para `[]`.
Decision: `airflow-execution::asset_lookup` faz as três consultas e devolve exatamente esse shape; o
alias expande via `asset_alias_asset` na ordem de `asset.id`.
Consequences: `harness/execution/assets.sh` compara reference e nativo byte a byte para nome, URI,
alias, nome/URI/alias desconhecidos e o status do parâmetro faltante (o corpo do 422 continua o
shape simples do port, ADR-037). Ficam abertos: `GET /execution/asset-events/by-asset` (e o filtro
por partição/extra), `POST /execution/asset-events` (registro de eventos pelo worker) e
`GET /execution/assets` sem filtro.

## ADR-052: `dag-runs/count` e `dag-runs/previous` são SQL direto, com query repetida parseada

Status: accepted (2026-11-21)
Context: o SDK usa `dag_runs.count` e `dag_runs.get_previous`
(`task-sdk/.../api/client.py:1018-1080`), que mandam `logical_dates`, `run_ids` e `states` como
**chaves repetidas** na query. O `previous` devolve o `DagRun` (mesmo shape de `GET /dag-runs/{id}`,
com `note` nulo porque a rota não carrega a relationship) e `count` devolve um inteiro puro.
Decision: `airflow-execution::runtime::{dag_runs_count,previous_dag_run}` fazem o SQL; o handler de
`count` usa `RawQuery` + `form_urlencoded` para aceitar chaves repetidas (o `Query` do axum não as
desserializa), e `previous` usa `Query` com `logical_date` em RFC3339. `dag_id` ausente é 422.
Consequences: `harness/execution/dag-runs.sh` compara reference e nativo byte a byte para count
(total, `states`, `run_ids`, `logical_dates`, dag inexistente) e previous (default, `state=running`,
`state=success`, antes do primeiro run, dag inexistente), congelando os runs com o scheduler/worker
parados. Ficam abertos: o filtro `partition_key`/`partition_key_regexp` do count (não existe na rota)
e `task-instances/count|states|previous|breadcrumbs`.

## ADR-053: As leituras de asset events seguem os parâmetros obrigatórios e o gate de regexp

Status: accepted (2026-11-21)
Context: `GET /execution/asset-events/by-asset` e `/by-asset-alias`
(`execution_api/routes/asset_events.py:110-229`) declaram `name` e `uri` **sem default** — o FastAPI
os trata como obrigatórios mesmo sendo anuláveis, então omitir um é 422; com ambos presentes e
vazios chega-se ao 400 "name and uri cannot both be None"; com ambos preenchidos o filtro é
`name AND uri` (sem checar `asset_active`), e com só um preenchido o filtro inclui `asset_active`.
`partition_key_regexp_pattern` é recusado com 400 enquanto `[api] regexp_query_timeout` não for
positivo (`common/parameters/search.py:304-314`). `created_dagruns` vem de `dagrun_asset_event`.
Decision: `airflow-execution::asset_events` reproduz os ramos, os filtros (after/before,
partition_key, extra como `jsonb @>`), a ordem/limite e o 400 do regexp desabilitado; `created_dagruns`
é uma consulta por evento na ordem de `dag_run.id`.
Consequences: `harness/execution/asset-events.sh` insere três eventos sintéticos (um ligado a um run,
um a um alias) e compara reference e nativo byte a byte para nome+URI, só nome, só URI, ordem
descendente, limite, `after`, `extra`, `partition_key`, regexp desabilitado, URI divergente, alias e
asset desconhecido, além dos 422 de parâmetro faltante. Ficam abertos: o statement timeout do
regexp quando habilitado e a paginação por cursor.

## ADR-054: `task-reschedules/{ti}/start_date` é o `min(start_date)` da tabela

Status: accepted (2026-11-21)
Context: o supervisor chama `client.get_reschedule_start_date` (com `try_number`, ignorado pela
rota) para reconstruir o contexto de uma task em modo reschedule;
`execution_api/routes/task_reschedules.py:41-45` devolve `min(task_reschedule.start_date)` como
`UtcDateTime | None`, sem checar se a TI existe, com `ti:self`.
Decision: `airflow-execution::runtime::reschedule_start_date` lê a tabela e devolve a data como
string JSON (ou `null`); a rota usa `authenticate(Some(id))`.
Consequences: `harness/execution/reschedules.sh` insere duas linhas sintéticas e compara reference e
nativo (mínimo correto, TI sem linhas → null, TI inexistente → null, 403 de `ti:self`). O estado
`up_for_reschedule` em si (PATCH `/state` + prontidão no scheduler) continua aberto.

## ADR-055: `up_for_reschedule` grava a linha de reschedule e espera a data no scheduler

Status: accepted (2026-11-21)
Context: um operador que levanta `AirflowRescheduleException` faz o task runner mandar
`RescheduleTask` (`task-sdk/.../task_runner.py:1724-1727`); a rota grava uma linha em
`task_reschedule` (`start_date=now`, `end_date`, `duration`, `reschedule_date`) e deixa a TI em
`up_for_reschedule` com `duration`/`end_date` e `next_method`/`next_kwargs` limpos
(`routes/task_instances.py:1042-1072`). A prontidão é o `ReadyToRescheduleDep`
(`ti_deps/deps/ready_to_reschedule.py`): pronto quando `now >= max(reschedule_date)`.
`SCHEDULEABLE_STATES` já inclui `up_for_reschedule`.
Decision: `airflow-execution` trata `up_for_reschedule` no `/state` (204); `airflow-readiness`
ganhou `reschedule_at` + `Wait::ReschedulePeriod` e `is_ready` espera enquanto
`reschedule_at > now`; o scheduler carrega `max(reschedule_date)` por TI em
`up_for_reschedule` e passa ao `TiState`.
Consequences: `harness/scheduler/reschedule.sh` roda um `PythonOperator` que levanta
`AirflowRescheduleException` nas duas primeiras tentativas e compara o stack original com o runtime
todo nativo: ambos terminam `success|try=1|reschedules=2|duration=true` (nenhum retry consumido).
Ficam abertos: mapped/looped, o gate de `reschedule` mode para TI em estado `None` (sensor limpo) e
as bounds de `RetryAction.RESCHEDULE` (o task runner as aplica antes de mandar a mensagem).

## ADR-056: O HITL nativo estaciona em `awaiting_input` e expõe o detalhe

Status: accepted (2026-11-21)
Context: o `HITLOperator` grava o pedido (`POST /execution/hitlDetails/{ti}`), depois levanta
`TaskAwaitingInput`; o task runner manda `awaiting_input` com `next_method`/`next_kwargs` e um
`timeout` opcional em ISO 8601 (`TIAwaitingInputStatePayload`, `task_runner.py:240-243`). A resposta
vem da Core API (`PATCH .../taskInstances/{task}/-1/hitlDetails`), que grava a resposta e resume a TI
para `scheduled` injetando `next_kwargs.event`; o scheduler então re-enfileira `execute_complete`.
Decision: `airflow-execution::hitl` implementa POST (upsert do pedido, limpando resposta antiga), GET
(parte de resposta) e PATCH (uma resposta; 409 na segunda); `/state awaiting_input` grava o estado,
`next_method`/`next_kwargs` e `trigger_timeout` (parser de `PTxS`/`PTxM`/`PTxH` ou segundos). O body do
POST ignora chaves extras como o `BaseModel` do reference (o SDK manda o discriminador `type`).
O scheduler já trata `awaiting_input` como não-final e não-agendável.
Consequences: `harness/execution/hitl.sh` roda um `ApprovalOperator` no stack original e no runtime
todo nativo, responde pelo Core API original e compara: `parked=awaiting_input|["Approve","Reject"]|…`,
`response=200`, `done=success|try=1` e `detail=true|["Approve"]`. Ficam abertos: o sweep de timeout
(`check_awaiting_input_timeouts`), a corrida "respondeu antes do park" (o reference resume na hora) e
as rotas HITL da Core API (servidas pelo api-server original).

## ADR-057: Rotas de leitura da TI no supervisor, nota do run e sweep de timeout do HITL

Status: accepted (2026-11-21)
Context: o supervisor do task SDK chama `task-instances/{count,states,breadcrumbs}`,
`task-instances/previous/{dag}/{task}`, `task-instances/{id}/dag-run-note`,
`task-instances/{id}/validate-inlets-and-outlets`, `dag-runs/{dag}/previous` e o `DELETE` de XCom
(`task-sdk/.../request_handlers.py:135-245`, `supervisor.py:2274-2290`). A rota compat
`GET /dag-runs/{dag_id}/previous` existe no source, mas na versão head ela é sombreada por
`GET /dag-runs/{dag_id}/{run_id}` (o cliente novo chama `/previous?dag_id=`); o servidor só serve a
versão head (ADR-004), então o port não a implementa. O sweep `check_awaiting_input_timeouts`
(`SJR:3900-3990`) resolve uma TI em `awaiting_input` cujo `trigger_timeout` passou: usa a resposta que
chegou, os `defaults` do pedido ou o evento de erro que o operador transforma em `HITLTimeoutError`;
o `responded_at` vai no formato do serde do SDK (`__classname__: datetime.datetime`) porque o
worker decodifica `next_kwargs` com `deserialize`.
Decision: `airflow-execution::task_reads` serve `count`, `states`, `breadcrumbs`, `previous`,
`dag-run-note` (null = no-op, vazio remove), o `DELETE` de XCom com a resolução de writer do
reference (o próprio attempt ou o único produtor vivo; dois produtores = 409) e
`validate-inlets-and-outlets` (lê os assets `__type: asset` da task na versão do run e devolve os
que não estão em `asset_active`). `/health/ping` responde o `JWTValidator`. O scheduler ganhou
`check_awaiting_input_timeouts` ao lado de `check_trigger_timeouts`.
Consequences: `harness/execution/routes.sh` compara as rotas novas sobre o mesmo fixture congelado
(contagens, mapa de estados, breadcrumbs, previous, nota do run e XCom apagado); `hitl.sh` prova o
sweep nos dois stacks: `timeout_default|success|try=1,timeout_fail|failed|try=1`, com
`defaults=["Approve"]|responded=true|by=false` e `unanswered=false`.
Shortcuts: `task_group_id` cai no fallback `task_id = group_id` (a árvore de task groups do
`serialized_dag` não é resolvida); `previous` e `validate-inlets-and-outlets` não têm o resolver de
loop/região. Ambos são os mesmos buracos já abertos de mapped/looped/region. Ficam pendentes as
rotas de connection-test e callbacks, que dependem do subsistema de callback e da criptografia do
connection test.

## ADR-059: O catch-all de GET `/api/` é nativo, com a tabela do OpenAPI como contrato

Status: accepted (2026-11-21)
Context: 221 dos 222 fallbacks do replay HTTP eram o mesmo caso: um GET para um path que não é
rota nenhuma (`/api/v2/stra%C3%9Fe`, `/api/v2//health`, `/api/v2/dags/`, um segmento unicode no
lugar de `section`/`option`/`monitor`). O reference responde isso no catch-all
`@app.get("/api/{_:path}")` com `{"error":"API route not found"}` (`core_api/app.py:221-224`) e
`/api/v1/...` com a mensagem de remoção (`:213-219`). O front door só conhecia as rotas nativas e
mandava todo o resto ao original, inclusive o que o original também trata como 404.
Decision: `crates/airflow-api-server/src/api_routes.rs` guarda os 94 paths do OpenAPI gravado
(ADR-003) e um matcher de segmentos (estático, `{param}` de um
segmento, `{param:path}` do resto). O `proxy` responde o catch-all sem tocar no original quando o
GET começa em `/api/`, não é `/api/v1` e não casa com nenhuma rota do contrato; rotas do contrato
que ainda não têm unit continuam no proxy. Seis rotas `{name:path}` são marcadas à mão porque o
OpenAPI remove o converter do path (`xcom.py:97`, `variables.py:56`, `connections.py`, `pools.py:55`,
`asset_state_store.py:124`, `task_state_store.py:232`).
Consequences: o path desconhecido responde o mesmo 404 do reference (status, `content-type` e body)
e deixa de contar como fallback; o número do replay HTTP deve cair de 57,4% para ~0,3%. O matcher
tem teste para rota estática, param, `:path`, barra final e segmento vazio.

## ADR-060: Backfills nativos e os list da CLI reusam a tabela do `dags list`

Status: accepted (2026-11-21)
Context: o replay HTTP ainda tinha 2 fallbacks reais (plugins e providers) e o da CLI estava em
74,3 %, dos quais 130 casos são traps de argumento inválido que imprimem o help do argparse. As
rotas `GET /api/v2/backfills` e `GET /backfills/{id}` (`routes/public/backfills.py:85-160`) são
consultas simples; as listas `airflow pools|connections|variables list`
(`cli/commands/{pool,connection,variable}_command.py`) usam o mesmo `AirflowConsole.print_as` do
`dags list`, com `SimpleTable` e largura máxima 200 (`simple_table.py:52,84-110`).
Decision: `airflow-ops::backfills` serve a coleção (o `dag_id` é obrigatório e o erro 422 usa o
corpo do pydantic, `QueryError::Missing`); `airflow-cli-dags::render` generaliza o renderer de 6
colunas para N colunas e o binário `airflow` responde `pools list`, `connections list` e
`variables list` direto do banco (as duas primeiras pelo `airflow-conn`, a terceira por
`variable_keys`).
Consequences: o replay HTTP fica em **387/387, 2 fallbacks (0,5 %)**, só `plugins` e `providers`,
que precisam da introspecção do ambiente Python; o replay da CLI fica em **183/183, 133 fallbacks
(72,7 %)**, dos quais 130 são `trap-*` (help do argparse) e 3 são `jobs check` inválido, `plugins
list` inválido e `providers list`. O renderer genérico tem o golden de `dags list` como regressão.

## ADR-061: Segredos em repouso usam Fernet com IV do CSPRNG do SO

Status: accepted (2026-11-21)
Context: `airflow_fernet::encrypt` usa IV zero e timestamp zero para reproduzir fixtures
(`fernet/src/port.rs:88-96`). Isso é deterministicamente igual ao fixture, mas inaceitável para
gravar `variable.val`, `connection._password`/`_extra` e o `connection_test` encriptado: IV repetido
com a mesma chave quebra a confidencialidade do CBC. O reference usa
`cryptography.fernet.Fernet.encrypt`, que sorteia 16 bytes de IV e grava o timestamp atual.
Decision: `airflow_fernet::encrypt_new` (mesmo módulo) usa `getrandom 0.4` (`getrandom::fill`) para
o IV e `SystemTime` para o timestamp, e mantém `encrypt` documentado como fixture-only. Os writes do
Core API que gravam segredo passam a chamar `encrypt_new`; nenhum caminho de produção usa o IV zero.
Consequences: o teste `fresh_encryption_round_trips_and_differs` prova o round trip e que dois
tokens do mesmo plaintext diferem. `getrandom` é a única dependência nova (CSPRNG do SO, já no
cache do workspace); `decrypt` continua aceitando MultiFernet. O dump de um segredo gravado pelo
port não é byte-comparável ao do original (IV/timestamp aleatórios) — a prova é o valor decriptado
e o `is_encrypted`, não o ciphertext.

## ADR-062: Escritas de pools e variables no front door, com o reference cobrindo o que o unit declina

Status: accepted (2026-11-21)
Context: a fase 4 pede as escritas de pools/variables/connections no Core API
(`routes/public/{pools,variables,connections}.py`). O corpo é validado por Pydantic
(`StrictBaseModel`), o que gera 422 com `input`/`ctx`; o `PATCH` aplica só `model_fields_set` (ou
`update_mask`), e o 409 de nome duplicado carrega a mensagem da constraint do Postgres no corpo
global. Reproduzir esses corpos à mão seria frágil.
Decision: `airflow-conn` ganhou `pool`, `pool_exists`, `insert_pool`, `delete_pool` e `variable`,
`variable_exists`, `insert_variable`, `update_variable`, `delete_variable_row`; a gravação de valor
usa `encrypt_new` (ADR-061) e cai para texto puro com `is_encrypted=false` quando não há
`[core] fernet_key` (como o `NullFernet`). O glue do front door implementa POST/GET/DELETE e o
PATCH de variable; quando o corpo tem forma que o unit não cobre (valor não-string, `team_name`,
`update_mask`, campo desconhecido, slots inválidos, nome duplicado de pool), ele **devolve a
requisição intacta** e o front door a encaminha ao reference. DELETE de variable/pool e os 404/400
são nativos.
Consequences: `harness/api/writes.sh` roda a mesma sequência nos dois lados (pools e variables,
incluindo os casos que declinam) e compara respostas e as linhas de `slot_pool`/`variable`; o
`val` encriptado não entra no dump, porque o IV aleatório muda o ciphertext — compara-se o valor
decriptado na resposta. `airflow-conn` também ganhou `connection`, `connection_exists`, `insert_connection` e
`delete_connection_row` (POST/GET/DELETE nativos; o PATCH de connection declina).
O PATCH de pool segue a validação do reference (o subconjunto enviado é revalidado como `BasePool`,
que exige `pool`, `slots` e `include_deferred`) e o de connection revalida `ConnectionBody`,
re-criptografa a senha quando ela vem e limpa `extra` com null. `update_mask` continua declinando ao
reference.
Ficam pendentes: `update_mask` nativo, o `extra` de provider sensível e os bulks
(`PATCH /pools|variables|connections`).

## ADR-063: Triggerer nativo com um child Python por trigger

Status: accepted (2026-11-21)
Context: o triggerer é o único serviço do compose sem nada em Rust. A referência mantém um
supervisor síncrono (job/heartbeat/DB) e um subprocesso asyncio compartilhado com protocolo de
socket (`jobs/triggerer_job_runner.py:215-360,496-852`), roda os triggers do usuário e, ao receber
um evento, chama `Trigger.submit_event` (`models/trigger.py:291-326`), que retoma as TIs deferidas
via `handle_event_submit`; um trigger que termina sem evento é falhado por `submit_failure`
(`:328-365`). O kwargs do trigger é serde-encoded + Fernet no banco (`:96-180`).
Decision: `crates/airflow-triggerer` implementa o job row `TriggererJob`, heartbeat, capacidade/
`assign_unassigned` (`:408-461`), `ids_for_triggerer` e `clean_unused` (`:252-289`); cada trigger
atribuído roda em um processo Python próprio (`scripts/triggerer_child.py`, embutido no binário)
que decripta o kwargs, importa a classe, roda o `run()` assíncrono e devolve uma linha JSON por
evento, com o payload já no serde do SDK; o pai grava `next_kwargs["event"]` e volta a TI para
`scheduled`, ou aplica `__fail__` quando o child falha. Um evento por trigger: o child é encerrado
após o primeiro evento (shortcut; upgrade quando um provider precisar de vários).
`airflow triggerer` e o binário `airflow-triggerer` sobem o processo.
Consequences: `harness/triggerer/run.sh` troca só o container do triggerer pelo processo nativo e
roda o canário: `CANARY MATCHES`, `triggers=0`, `alive=true`, `deferrable=success|try=1` nos dois
lados. Ficam abertos: asset watchers, callbacks, triggers multi-evento, `render_template_fields`
(contexto de templates) e `--queues`/`--team-name`.

## ADR-064: Login FAB nativo (`/auth/token`) com os hashes do Werkzeug

Status: accepted (2026-11-21)
Context: o único caminho de autenticação real do api-server era o token de dev; a UI e os clientes
fazem `POST /auth/token` com usuário/senha (`fab_auth_manager.py:412-437`,
`api_fastapi/routes/login.py:70-96`) e recebem um JWT HS512 com `aud=apache-airflow`,
`sub=<id>`, `jti` hex, `iss`, `nbf`/`iat`/`exp` (`[api_auth] jwt_expiration_time`, 24 h). A senha
no `ab_user` é um hash Werkzeug (`scrypt:32768:8:1$salt$hex`; `pbkdf2` também é aceito) e o login
atualiza `login_count`/`fail_login_count`/`last_login` (`override.py:2269-2302,1740-1770`), com um
hash falso para equilibrar o tempo de um usuário inexistente.
Decision: `airflow-fab` verifica scrypt (crate `scrypt`, params lidos do hash) e pbkdf2 (`pbkdf2`
+ `sha2`, sha256), compara em tempo constante e reproduz a busca (username case-insensitive,
depois email exato), o `active`, as estatísticas e o hash falso. `airflow_auth::login_token` minta
o JWT com o mesmo header (`kid=not-used`) e claims. O front door serve `POST /auth/token`
(201/401/400) e o token mintado é aceito pelo api-server original.
`airflow users create` ganhou `create_user` (role por nome, username único case-insensitive,
`nextval` explícito porque as colunas não têm default) e `hash_password` (scrypt com sal de 16
caracteres do CSPRNG e rejeição do módulo, como o Werkzeug).
Consequences: `harness/api/auth.sh` compara os dois stacks (login por username e email, senha
errada, corpo incompleto, estatísticas no `ab_user`) e prova a interoperabilidade: 16 linhas
idênticas, `token-on-original=200`; `harness/api/users.sh` prova o `users create` (criação,
duplicado, role inválida e login do usuário novo no api-server original). Ficam abertos: sessão de
UI (cookie assinado do Flask), roles/permissões e o refresh middleware. A sessão da UI ficou:
`GET /api/v2/auth/login|logout` (redirects e cookie `_token`), `/ui/auth/me` e `/ui/auth/token`
(`api` 24 h, `cli` 1 h) nativos; `/auth/login/` e `/auth/logout` caem no fallback FAB (ADR-106).
`harness/api/session.sh` compara tudo no A/B e o cookie autentica nos dois servidores.

## ADR-065: O api-server nativo serve os assets 3.4.0 da UI

Status: accepted (2026-11-21)
Context: a UI do 3.4.0 é um `dist` de 24 MB em `airflow/ui/dist` (593 bytes de `index.html` +
assets com hash). O reference monta `StaticFiles(directory=dist, html=True)` em `/static` e um
catch-all que devolve o `index.html` para qualquer `/ui/...` (`core_api/app.py:172-199,226-234`);
o `index.html` é um template Jinja com `backend_server_base_url` e um loop de preload de bundles
React, e o Jinja remove um newline final do template (`keep_trailing_newline=False`).
Decision: `crates/airflow-api-server` serve `/ui`, `/ui/*` (shell + fallback SPA) e `/static/*` (arquivo com MIME por
extensão) a partir de `RUST_UI_DIST`; sem a variável, as rotas continuam no proxy. O `index.html` é
renderizado em Rust (base `/` ou o path de `[api] base_url`, loop de preload vazio — não há
plugin React no stack) e o caminho é validado contra `..`, `\` e segmentos vazios antes do join.
Consequences: `harness/api/ui.sh` copia o dist do container com `docker cp` e compara shell, ícone,
bundle, 404 e fallback: 7 linhas idênticas, incluindo o sha256 do bundle de 6,4 MB.
`/static/i18n/languages.json` e `/static/i18n/locales/*` ficam no fallback: o upstream registra
essas rotas dinâmicas (plugins) antes do mount estático, e o dist não contém `languages.json`; sem
elas o i18next não inicializa e o `#root` do React fica vazio. As rotas do `ui_router` do upstream
(`/ui/config`, `/ui/dags`, `/ui/assets`, `/ui/calendar/*`, `/ui/dashboard/*`, `/ui/dependencies`,
`/ui/gantt/*`, `/ui/grid/*`, `/ui/partitioned_dag_runs`, `/ui/structure/*`, `/ui/teams`,
`/ui/auth/menus`, listadas em `crates/airflow-api-server/src/units/airflow_ui.rs`) também ficam no
fallback, porque o upstream registra o `ui_router` antes do catch-all: só um path sem rota recebe o
`index.html`. Fica aberto: bundles de React de plugin no preload e o `index.html` de dev mode.

## ADR-066: `dagWarnings` e favoritos nativos

Status: accepted (2026-11-21)
Context: a UI mostra avisos de parse (`/api/v2/dagWarnings`) e o coração do DAG
(`POST /dags/{dag_id}/favorite|unfavorite`). O `warning_type` aceita o enum
(`asset conflict`, `duplicate dag id`, `non-existent pool`, `runtime varying value`, `task group
cycle`) **ou** uma string com tag no formato `^[a-z][a-z0-9_]*:[a-z0-9_.\-]+$`; por isso o 422 do
pydantic traz dois erros (`str-enum[DagWarningType]` e `constrained-str`). O filtro percent-decode
o valor (`runtime%20varying%20value`). Favoritar grava `dag_favorite (user_id, dag_id)` com
409/404 (`routes/public/dags.py:461-521`) e o `/details` já lê `is_favorite` para o usuário do
token.
Decision: `crates/airflow-dags::dag_warnings` serve a coleção com `dag_id`/`warning_type`, paginação,
order allow-list e o PK (`dag_id`) como tiebreaker, e reproduz o corpo de 422 dos dois ramos;
`crates/airflow-dags::dag_favorite` grava/remove a linha do usuário. O front door liga as duas rotas.
Consequences: `harness/api/dag-warnings.sh` compara os 2 avisos do seed (mensagens multilinha),
filtros, `order_by`, 422 e 400; `harness/api/favorites.sh` compara 204/409/404 e o `is_favorite`
do `/details` antes/depois. Ficam abertos: filtro repetido (IN) e o `is_favorite` no filtro/lista
de DAGs.

## ADR-067: Autorização FAB por rota

Status: accepted (2026-11-21)
Context: o front door autenticava o JWT mas não consultava as permissões FAB; qualquer usuário
válido (Viewer incluído) podia escrever. O reference decora cada rota com `requires_access_dag`
(método + `DagAccessEntity`) ou `requires_access_{variable,connection,pool,view}` e resolve
`(fab_action, resource)` contra `ab_user_role → ab_permission_view_role → ab_permission_view →
ab_permission/ab_view_menu` (`fab_auth_manager.py:456-514,786-875`). O `is_authorized_dag` checa a
entidade (`DAG Runs`, `Task Instances`, `XComs`…), o DAG global `DAGs` ou o específico `DAG:<id>`,
e a lista usa `DAGs|can_read` ou qualquer `DAG:<id>|can_read`. O `clearTaskInstances` autoriza com
método PUT e `TASK_INSTANCE`; favoritos com GET.
Decision: `airflow_fab::authorize` carrega as permissões do usuário e reproduz `authorize_dag`;
`crates/airflow-api-server/src/units/permissions.rs` mapeia cada rota nativa para `Public`/`Auth`/`Resource`/`Dag`;
`auth::authorize` roda depois do `require` e responde 403 `{"detail":"Forbidden"}`. As rotas ainda
não portadas continuam no proxy e são autorizadas pelo api-server original.
Consequences: `harness/api/permissions.sh` cria um usuário Viewer e compara 30 chamadas nos dois
stacks (leituras de DAG/assets/pools/jobs/warnings 200, writes/variáveis/connections/config/
eventLogs 403, favoritos 204, sem token 401): 30 linhas idênticas. O replay HTTP segue 387/387.
Ficam abertos: permissões por time/multi-team, o cache TTL do FAB e as rotas que só existem no
proxy.

## ADR-068: `DELETE /dagRuns/{run}` nativo

Status: accepted (2026-11-21)
Context: o route de delete (`routes/public/dag_run.py:174-193`) apaga só runs em
`queued`/`success`/`failed` (`DagRunMutableStates`), responde 409 para os outros estados e 404
quando o run não existe; o `task_instance` tem FK `(dag_id, run_id)` com `ON DELETE CASCADE`.
Decision: `crates/airflow-dags::delete_run` lê o estado, valida a lista mutável e apaga a linha; o glue
devolve 204/404/409 com as mensagens do reference. A autorização é `DELETE` + `DagAccessEntity.RUN`
(`can_delete|DAG Runs` e `can_edit` no DAG), já coberta pelo mapa do ADR-067.
Consequences: `harness/api/run-delete.sh` cria três runs (datas lógicas distintas — o índice
único `(dag_id, logical_date)` rejeita datas repetidas) e compara: 204 para queued/success, 409 para
running, 404 para desconhecidos e as contagens de runs/TIs antes/depois (3/15 → 1/5).

## ADR-069: Leitura de um XCom no Core API

Status: accepted (2026-11-21)
Context: o modal de XCom da UI chama
`GET /dags/{dag}/dagRuns/{run}/taskInstances/{task}/xcomEntries/{key}?deserialize=false` e espera
o valor bruto; a página do XCom usa `deserialize=true` e espera o valor renderizado pelo
`airflow.serialization.stringify`. O reference lê a linha mais nova (`get_many(...).limit(1)`),
resolve `map_index`/região e monta o `XComResponseNative`; o `OmitsMissingRegion` tira
`region_id`/`region_index` das linhas fora de região.
Decision: `crates/airflow-dags::xcom_detail` serve `deserialize=false` (valor jsonb bruto, linha mais nova por
`timestamp`, `map_index` = `region_index`) com o mesmo 404; `deserialize=true`/`stringify=true`
continuam no proxy até o stringifier do SDK ser portado. O `XcomEntry` da lista é reutilizado
(`flatten`) e o campo `value` entra por último.
Consequences: `harness/api/xcom.sh` insere um XCom plano e um serde-encoded num run congelado e
compara 6 chamadas: valor 42, o dict serde bruto, o renderizado via proxy
(`builtins.int@version=1(7)`), 404 para chave e `map_index` errados — tudo idêntico.

## ADR-070: Leituras de HITL no Core API

Status: accepted (2026-11-22)
Context: a página Required Actions (e o selo Needs review) chama
`GET /dags/{dag_id}/dagRuns/{dag_run_id}/hitlDetails` com `order_by`, `response_received`,
`state`, `task_id_prefix_pattern`, `subject_search`, `created_at_*` e paginação; o modal lê
`…/taskInstances/{task_id}/{map_index}/hitlDetails` e `…/hitlDetails/tries/{try_number}`. O
reference monta o `HITLDetail` a partir de `hitl_detail` + a TI (`hitl.py:120-159,296-372,373-470`;
`datamodels/hitl.py:80-136`), com `working_set` na leitura simples e em todas as tentativas no
histórico; a coleção ordena por `ti_id` por padrão e sempre acrescenta o PK como desempate
(`sort.py:80-168`).
Decision: `crates/airflow-dags::hitl` serve as três rotas. Os filtros reproduzem `_SearchParam` (`|` = OR,
`~` = tudo), `_PrefixSearchParam` (range case-sensitive) e `FilterParam` (`state` com
`none`/`no_status` → NULL, `response_received`, `responded_by_*`, `created_at_*`, `region_*`);
`map_index` usa a expressão pública (`models/task_coordinates.py:106-112`) e `rendered_map_index`
a expressão do hybrid (`taskinstance.py:1445-1453`). O `task_instance` reutiliza os serializadores
existentes, agora com `by_id` (inclui tentativas arquivadas). A autorização é `GET` +
`DagAccessEntity.HITL_DETAIL` → recurso `HITL Detail` (`fab_auth_manager.py:190`), e o `~` do path
vira lista (`security.py:213-215`).
Consequences: `harness/api/hitl-details.sh` compara **34 chamadas** byte a byte (filtros, ordem,
paginação, as duas variantes de 404, os 422/400 e a tentativa arquivada some da coleção mas aparece
no `tries`), com timestamps e ids congelados/normalizados; `harness/api/permissions.sh` passou a
comparar as duas leituras do Viewer (o seed lhe dá `HITL Detail`) nos dois stacks. Ficam abertos: regiões — `map_index`
endereça `region_index` direto, sem `CoordinateResolver`, então loops/mapped não são endereçáveis;
`teams`; o `readable_ti_filter` para usuário com grant por DAG; e dois formatos de erro que o
reference responde com 500/422 de banco com ID aleatório (data solta em `created_at_*` e inteiro
acima de i64), onde aqui a data vira meia-noite UTC e o inteiro é clampado.

## ADR-071: Serialização de datetime do pydantic

Status: accepted (2026-11-22)
Context: ao provar o corpo de `HITLDetail` (que embute `TaskInstanceResponse`) apareceram três
formatadores locais divergentes do pydantic v2: `dag_list` e `jobs` cortavam os zeros à direita
(`.5Z` em vez de `.500000Z`), enquanto `dag_versions`/`xcoms` emitiam `.000000Z` para microssegundo
zero. O pydantic emite a fração de **seis dígitos** quando o microssegundo é diferente de zero e
nenhuma quando é zero; `datetime.isoformat()` do Python segue a mesma regra.
Decision: uma regra só — `{base}` ou `{base}.{micros:06}` + `Z`; `dag_versions`/`xcoms` delegam a
`dag_list::isoformat_z`, e `python_isoformat` (run_id `manual__…`) mantém seis dígitos com
`+00:00`.
Consequences: o A/B de HITL fica byte-idêntico sem normalizar data; o corpus HTTP/CLI não muda
(o normalizador `timestamps` já cobria esses campos, ADR-021). `execution::port` e `ops::port` já
seguiam a regra.

## ADR-072: Task state store no Core API

Status: accepted (2026-11-22)
Context: a aba Task state store da UI lê e escreve
`/dags/{dag}/dagRuns/{run}/taskInstances/{task}/state-store[/{key:path}]`. O reference
(`task_state_store.py:36-370`) resolve o escopo (`map_index`/região), valida corpos estritos
(`TaskStateStoreBody`/`PatchBody`, valor não nulo, `max_value_storage_bytes`), grava o texto do
`json.dumps` via `_build_upsert_stmt` (`state/metastore.py:246-320`), aplica
`default_retention_days` para `expires_at="default"` e devolve `updated_at`/`expires_at` no formato
do pydantic. Listar e ler não exigem que a TI exista; escrever e limpar exigem, com `working_set`
(só a tentativa corrente).
Decision: `crates/airflow-dags::task_state_store` serve as seis rotas. O valor é gravado com
`airflow_daghash::python_json`; `expires_at` aceita `"default"`, `null`, datetime aware e o
timestamp numérico que o pydantic coage; `all_map_indices` inválido repete o erro cinco vezes
(as cinco dependências encadeadas). A resolução de região é direta por `region_index` (sem
`CoordinateResolver`, como em ADR-070), e `all_map_indices` só expande para a região sentinela.
Consequences: `harness/api/task-state-store.sh` compara **47 chamadas** byte a byte (put/get/list/
patch/delete, as formas de expiração, corpos estritos, paginação, chaves com `/`, os 404 de TI e
chave, a validação de escopo e a tentativa arquivada: escrita 404, leitura ainda lista). Abertos:
regiões dinâmicas (`all_map_indices` numa região elevada), o texto exato do erro para datetimes
malformados fora dos dois casos provados, e os limites de página vêm do default (100), não de
`[api] maximum_page_limit`.

## ADR-073: Logs de task no Core API

Status: accepted (2026-11-22)
Context: o visualizador de logs da UI chama
`/dags/{dag}/dagRuns/{run}/taskInstances/{task}/logs/{try_number}` (NDJSON por padrão na UI, JSON
para debug) e `externalLogUrl/{try_number}`. O reference resolve o arquivo pelo template do run
(`log_template_id`), lê o arquivo local e/ou o log server do worker, parseia cada linha
(`StructuredLogMessage`), ordena por `int(timestamp_ms) * 10^7 + linha`, deduplica vizinhos iguais e
prepende o grupo de fontes (`log.py:60-200`, `log_reader.py:65-180`,
`file_task_handler.py:180-940`). A resposta JSON leva `{"content": [...], "continuation_token":
null}` e o NDJSON usa `model_dump_json` (timestamp null incluído); o corpo de `try_number=0` tem as
três mensagens de "sem log".
Decision: `crates/airflow-dags::logs` serve nativamente **task terminada com arquivo local único**, template
de filename embutido (`log_template` 1 ou 2), sem região e sem token: parseia as linhas JSON/plain
com o timestamp pegajoso, aplica a sort key e a dedupe do reference, e monta o gruppo de fontes com
o caminho do container. O delete/`PUT` de `full_content` não muda a leitura local (o reference só o
repassa ao handler). Todo o resto é recusado e proxied pela rota antes de consumir o request:
`token`, parâmetros de região, task `running`/`deferred` (log server do worker), arquivo
ausente/rotacionado, template customizado e `remote_logging` ligado no `externalLogUrl`. O adapter
do harness lê `$PWD/logs` e imprime `/opt/airflow/logs` via `RUST_LOG_DISPLAY_FOLDER` (como
`RUST_UI_DIST`, ADR-065).
Consequences: `harness/api/logs.sh` compara **20 chamadas** byte a byte: NDJSON e JSON sobre um
arquivo congelado (ordem fora de hora, plain line com timestamp, duplicata, unicode), as três
mensagens de `try_number=0` (skipped/upstream_failed), 404/422/406, e os declines (token, running,
arquivo ausente, rotacionado, template custom, `map_index`). Abertos: streaming/continuação de task
em execução, rotação/interleave de arquivos, renderização de templates Jinja customizados e
regiões.
Update (2026-12-17): a página de logs da UI nativa não passa pelo proxy, então o leitor também
responde 200 para arquivo ausente, vazio ou dividido (`harness/ui-parity/tests/access/task-logs.spec.ts`).
O log server do worker continua fora: sem arquivo local, o grupo de fontes diz isso em vez do erro de
conexão do reference.
Update (2026-12-18): o leitor nativo cobre todo o 3.4.0 sem código de provider. `crates/airflow-dags::logs`
serve arquivos locais (rotacionados/divididos, regiões), templates customizados de filename (Jinja e
`str.format` sem spec), o log server do worker e o do triggerer (JWT HS512, URL/requote, sufixo
`.trigger.<job>.log`, 403/404/erro HTTP, hostname vazio, queda para o local no 404, resolução de
executor de `running` como `ExecutorLoader`), os estados `running`/`deferred` e `finished`/`up_for_retry`
sem arquivo local, o token de continuação JSON (`{"end_of_log": false, "log_pos": N}` assinado com
`URLSafeSerializer`, com chave por processo quando `api.secret_key` não está configurado), a entrada
`?token` (400 `Bad Signature. Please use only the tokens provided by the API.`, `log_pos` pulando o
grupo de fontes e as linhas já lidas no JSON), o header `Airflow-Continuation-Token` nas respostas
NDJSON (o dicionário inicial de metadata, calculado antes do generator, como no reference) e o
`externalLogUrl` com a validação/resolução do `TaskScopeDep` antes do 400 do handler sem link externo.
Ficam proxied o que executa código Python de provider ou usuário: `remote_logging` e configs
customizadas (`logging_config_class`, `interleave_timestamp_parser`, `task_log_reader` que não seja
`task`), template `str.format` com conversão/spec, executor de `running` fora de Local/Celery ou com
`multi_team`, e `externalLogUrl` com `remote_logging` ligado. `harness/api/logs.sh` compara **63
chamadas** byte a byte (corpo e header `Airflow-Continuation-Token`), com o sidecar real do
`serve_logs` do worker e do triggerer (`harness/api/compose.log-server.yaml`).

## ADR-074: Dependências da task instance no Core API

Status: accepted (2026-11-22)
Context: a aba Dependencies chama
`GET /dags/{dag}/dagRuns/{run}/taskInstances/{task}[/{map_index}]/dependencies`. O reference só
avalia `SCHEDULER_QUEUED_DEPS` quando a TI está em `None`/`scheduled`
(`task_instances.py:381-429`), monta `{name, reason}` de cada dep falha e ordena por nome; o 404 é
uma tupla de um item (o JSON sai como `["..."]`). As deps leem o estado da TI/run, `dag.is_paused`,
o pool (`open_slots`/`occupied_slots` com `include_deferred`), a contagem de TIs `running` da DAG e
as datas da versão serializada (`max_active_tasks`, `start_date`); `dag.get_task` dá à task a
`start_date` da DAG quando ela não tem a sua.
Decision: `crates/airflow-dags::dependencies` reproduz o conjunto inteiro e devolve a coleção
ordenada por nome; o glue resolve o escopo/regiões nativamente e não há mais precheck de proxy.
O módulo decodifica `serialized_dag.data`/`data_compressed` (e rows string), devolve `[]` quando a
versão ou a task não existem, e calcula `max_active_tasks`, `max_active_tis_per_dag*`, datas de
task/DAG (herdadas como o reference), `logical_date` futuro (relógio atual), pool/team (incluindo o
`ValueError` de `multi_team=false` e mismatch de team) e contagens `working_set`.
Consequences: `harness/api/dependencies.sh` (scheduler parado para a TI não ser agendada) compara
**21 leituras** byte a byte: `[]` para success/scheduled, `Task Instance State` para `None`,
`Dagrun Running`, `Dag Not Paused`, pool inexistente, pool sem slots, as datas de task/DAG e o
futuro, concorrência por DAG/run, pool de team, versão/task ausentes, regiões (`region_id` no query
e no path) e o 404 (com tupla). Abertos: `Task Instance Slots Available` não é exercitado (exigiria
16 TIs running ou uma versão com `max_active_tasks=0`).

## ADR-075: Asset state store no Core API

Status: accepted (2026-11-22)
Context: a aba Asset state store chama `/assets/{asset_id}/state-store[/{key:path}]`
(`asset_state_store.py:36-205`). O reference exige que o asset exista (`Asset with id N not found`),
lista/ordena por `key`, grava com `kind="api"` e atribuição de execução nula
(`state/metastore.py:332-372`), valida `AssetStateStoreBody` (estrito, `value` não nulo,
`max_value_storage_bytes`) e serializa `last_updated_by` com os campos de região omitidos quando
`region_id` é nulo ou a região sentinela (`common/region.py:44-54`).
Decision: `crates/airflow-assets::state_store` serve as cinco rotas (GET lista/chave, PUT chave, DELETE
chave/lista) sobre a tabela `asset_state_store`; o PUT grava o texto do `python_json` e
`kind='api'`, e a leitura devolve a atribuição de escritores task/watcher que a Execution API já
grava. O handler de assets passa a aceitar PUT/DELETE só nesse prefixo.
Consequences: `harness/api/asset-state-store.sh` compara **22 chamadas** byte a byte: lista vazia,
PUT/GET/lista, corpo nulo/estrito, chave com `/`, paginação, 404 de asset/chave, id inválido e duas
linhas semeadas com `kind='task'` (uma sentinela, sem campos de região; outra com região, com
`region_id`/`region_index`). Abertos: ids fora de i32 (o reference aceita inteiro do Python),
`max_value_storage_bytes` além do valor default e o asset por nome/URI (só o caminho por id).

## ADR-076: `PUT /parseDagFile/{file_token}` nativo

Status: accepted (2026-11-22)
Context: o botão Reparse da UI envia
`PUT /api/v2/parseDagFile/{file_token}` com o token que o `/dags` devolve (ADR-066). O reference
decodifica o `URLSafeSerializer` do `[api] secret_key`, resolve os Dags do arquivo por
(bundle, `relative_fileloc`), exige `REPARSE_ALL` ("All Reparses") quando não há Dag e um
`import_error` para o arquivo, senão exige `can_put` em algum dos Dags; loga a ação (com o
`file_token` mascarado como `***` pelo `secrets_masker`) e insere
`dag_priority_parsing_request` com id `md5(f"{bundle}:{fileloc}")`, respondendo **201 com corpo
`null`** (`dag_parsing.py:29-44`, `security.py:231-297`, `models/dagbag.py:292-320`).
Decision: `crates/airflow-dags::parse` decodifica o token (HMAC-SHA1 do itsdangerous, payload sem
compressão), lista os Dags, checa o `import_error`, insere a linha com o md5 determinístico e o
glue faz a autorização FAB e o `action_log` (path param mascarado) antes do insert. O id do
registro e o `extra` do log são determinísticos.
Consequences: `harness/api/parse.sh` compara **5 chamadas HTTP + 4 dumps** (a linha da fila, o
audit, as contagens): admin 201/`null` + linha/audit, token adulterado 404, arquivo sem Dag e sem
import error 404, Viewer 403 ("Forbidden" e a mensagem de `REPARSE_ALL`). Abertos: tokens
comprimidos (zlib do itsdangerous), multi-team no `REPARSE_ALL` e o request duplicado — o
reference estoura a PK e devolve o 500 de banco com ID aleatório; aqui o insert devolve um 500
com detalhe simples. O **dag-processor nativo** ainda não consome a fila prioritária (U6): no
hybrid quem a lê é o dag-processor original.

## ADR-077: `POST /assets/{asset_id}/materialize` nativo

Status: accepted (2026-11-22)
Context: o modal de criar evento/materializar asset chama
`POST /api/v2/assets/{asset_id}/materialize` (`assets.py:436-537`): resolve o **único** Dag cujo
`TaskOutletAssetReference` produz o asset (404 se nenhum, 409 se mais de um), exige `can_create` em
Assets, `can_post`/RUN no Dag e `can_put` no Dag quando `drain_dag`, e cria um run
`run_type=asset_materialization` com o mesmo `TriggerDAGRunPostBody` do `POST /dagRuns`
(`MaterializeAssetBody` só torna `logical_date` opcional). A resposta é o `DAGRunResponse` 200; o
`action_logging` roda antes do handler.
Decision: um `RunKind` (Manual/AssetMaterialization) parametriza `create_run`: prefixo do run_id,
checagem de `allowed_run_types` e valor da coluna `run_type`. `MaterializeAssetBody` aceita
`logical_date` ausente e o `drain_dag` entra na allow-list do corpo (o manual também passou a
aceitá-lo, como o reference). O glue resolve os produtores, faz as duas autorizações FAB, loga e
chama o mesmo write.
Consequences: `harness/api/materialize.sh` compara **5 chamadas + 3 dumps**: run `mat_1`
(`asset_materialization`/`rest_api`, conf/note), a linha da fila, o audit (`asset_id`, corpo e
`method`), `drain_dag` (`is_paused=false|is_draining=true`), 404 sem produtor, 409 com dois Dags,
o `logical_date` opcional e a auditoria. Abertos: `allowed_run_types` sem
`asset_materialization` (o 400 não está no harness), multi-team, o mascaramento de conf do
`secrets_masker` no audit (só o `file_token` é mascarado) e o 409 de run duplicado (correlation ID
aleatório).

## ADR-078: `listMapped` no Core API

Status: accepted (2026-11-22)
Context: o seletor de map index da UI chama
`GET /dags/{dag}/dagRuns/{run}/taskInstances/{task}/listMapped` com `limit` e
`order_by=map_index` (`MapIndexSwitcherButton.tsx`). O reference lista as linhas com
`public_map_index >= 0` (as expansões da própria task), ordena por `map_index` + PK por padrão, e
quando não há linhas resolve a task da versão do run: 404 "Task id X not found" ou "is not mapped";
o `TaskInstanceResponse` inclui `region_id`/`region_index` só quando a linha tem região
(`OmitsMissingRegion`) e o `rendered_map_index` público (`str(region_index)` quando o template não
gravou um) (`task_instances.py:205-360`, `datamodels/task_instances.py:60-117`).
Decision: `crates/airflow-dags::mapped_task_instances` serve a rota para `limit`/`offset`/`order_by`; qualquer
outro filtro (`state`, `map_index`, região, datas, pool…) é recusado no glue e proxied. O
serializador de TI passou a incluir os campos de região nas linhas regionais e a calcular o
`rendered_map_index` público; `task_display_name` cai para `task_id` quando a expansão deixa a
coluna nula. O default é a expressão pública de map index + `id`.
Consequences: `harness/api/list-mapped.sh` compara **11 chamadas** com uma run de
`example_task_state_store_mapped` (3 índices): leitura default, página, `-map_index`,
`rendered_map_index`, os filtros proxied (state/map_index/região), 400/422 de ordem/limite e os dois
404. Abertos: os demais filtros da rota, `region_id`/`region_index` (proxy), loops
(`in_loop`/`loop_iteration` seguem false/null) e o desempate do `rendered_map_index` composto do
reference.

## ADR-079: `upstreamAssetEvents` nativo

Status: accepted (2026-11-22)
Context: o grafo de assets consulta
`GET /dags/{dag}/dagRuns/{run}/upstreamAssetEvents` (`dag_run.py:275-320`) para mostrar os eventos
consumidos pelo run. A resposta é `AssetEventCollectionResponse` com o asset (`uri`/`name`/`group`),
a origem, `created_dagruns` e o flag `triggering`: só o evento **mais recente** consumido por cada
run criado é o gatilho (`services/public/assets.py:31-71`, `common/db/assets.py:80-116`). A rota
exige `can_read` em Assets **e** DAG Runs.
Decision: `crates/airflow-assets::upstream_events` serve a rota para usuários com leitura global de DAGs
(o admin e o Viewer do seed); um usuário só com grants por DAG continua no proxy, porque o
reference filtra `created_dagruns` pelos Dags legíveis. O glue faz a checagem extra de Assets.
Copiei a regra de gatilho com `not exists` sobre (timestamp, id) e ordenei os created runs por PK.
Consequences: `harness/api/upstream-events.sh` compara **4 chamadas**: dois eventos consumidos com
created runs e `triggering` (falso no antigo, verdadeiro no novo), run sem eventos, 404 e a leitura
do Viewer. Abertos: o filtro por Dag legível (proxy), o redact do `extra` pelo `secrets_masker` e
multi-team.

## ADR-080: `GET /assets/events` nativo para o grafo

Status: accepted (2026-11-22)
Context: o nó de asset do grafo consulta
`GET /api/v2/assets/events?source_dag_id=…&source_run_id=…` (`AssetNode.tsx`) para achar o evento
do run. A rota usa o mesmo `AssetEventCollectionResponse`/`serialize_asset_events` do
`upstreamAssetEvents` (ADR-079), com `order_by` default `timestamp` e filtros por asset, origem,
partição, nome, `extra` e ranges. No nosso roteador axum `/api/v2/assets/{asset_id}` capturava
`/assets/events` antes de qualquer literal, então a rota nativa nem podia existir sem uma rota
literal própria.
Decision: `crates/airflow-assets::upstream_events::asset_events` serve a lista para
`source_dag_id`/`source_run_id` + `limit`/`offset`/`order_by` (default `timestamp` + PK), reusando
o serializador e a regra de `triggering` do ADR-079. Qualquer outro filtro é recusado no glue e
proxied; usuários sem leitura global de Dags também. A rota literal `/assets/events` foi registrada
antes da rota de detalhe.
Consequences: o `harness/api/upstream-events.sh` passou a comparar **10 chamadas**: as 3 de
`upstreamAssetEvents`, 5 de `/assets/events` (filtro de origem, `-timestamp`, página, filtro
proxied por nome e 400 de ordem) e as 2 leituras do Viewer; tudo byte a byte. Abertos: os demais
filtros (`asset_id`, nome, partição, `extra`, ranges), o filtro por Dag legível (proxy) e o redact
do `extra`.

## ADR-081: Leitura de um import error e de um event log

Status: accepted (2026-11-22)
Context: `GET /importErrors/{id}` (`import_error.py:65-130`) devolve a linha, mas o reference ainda
autoriza por arquivo: com Dags registradas, o usuário precisa ler pelo menos um Dag do arquivo (e o
stacktrace é redigido se não lê todos); sem Dags, exige a view `All Import Errors`. Já
`GET /eventLogs/{id}` (`event_logs.py:82-102`) lê uma linha `log` com `dttm` não nulo; um id não
inteiro responde **400** `{"detail":"'event_log_id' must be an integer"}`, não o 422 do pydantic.
Decision: `crates/airflow-ops` ganhou as duas leituras e o glue as serve para quem tem leitura global de
Dags; leitores só com grants por Dag continuam no proxy (a redação parcial do stacktrace não está
portada). Na branch sem Dag registrado o glue checa `can_read` em `All Import Errors` e devolve a
mensagem do reference; o id inválido do event log reproduz o 400.
Consequences: `harness/api/ops-reads.sh` (dag-processor parado, senão ele apaga o import error de
um arquivo que voltou a parsear) compara **9 chamadas**: o event log (200/404/400), o import error
sem Dag como admin (200) e Viewer (403), o import error de `canary.py` nos dois papéis (200) e os
404/422. Abertos: leitores parciais (proxy) e multi-team.

## ADR-082: Clear de um Dag run no Core API

Status: accepted (2026-11-22)
Context: o botão Clear da página do run chama
`POST /dags/{dag}/dagRuns/{run}/clear` (`dag_run.py:323-370`), com `DAGRunClearBody`
(`dry_run=true` por padrão, `only_failed`, `only_new`, `run_on_latest_version`, `note`). O clear
real usa o mesmo `clear_task_instances` do `clearTaskInstances` (nosso `clear.rs`), mas devolve o
**DagRun** e aplica a nota no run (`patch_dag_run_note`); `only_new` cria TIs das tasks novas e
`dry_run` devolve a coleção de TIs.
Decision: `crates/airflow-dags::clear_run` serve o clear completo (`dry_run=false`, `only_failed=false`,
`only_new=false`, sem `run_on_latest_version`, DAG sem mapped) chamando o `clear()` existente com
`only_failed=false` explícito (o default do corpo de `clearTaskInstances` é `true`), atualizando a
nota e relendo o run. O glue decide pelo corpo e, quando o shape não é suportado, devolve a request
reconstruída ao proxy; `permissions.need` autoriza como `PUT`/RUN e o `action_log` grava
`clear_dag_run`.
Consequences: `harness/api/clear-run.sh` (scheduler parado) compara **7 chamadas + 4 dumps**: o
dry-run (proxy), o clear real com nota (run `queued`, `clear_number` 1, tentativas arquivadas e
sucessoras), `only_failed`/`only_new` (proxy), 404, o 422 de `only_new+only_failed` e o clear sem
nota; o dump de TIs e o audit batem. O harness normaliza o `flaky` (apaga tentativas não correntes
e fixa a corrente em `try=1`) para o dry-run ser determinístico. Abertos: mapped/loops,
`run_on_latest_version` e os modos dry-run/only_* (proxy).

## ADR-083: Clear em massa de Dag runs

Status: accepted (2026-11-23)
Context: o "Clear" da lista de runs chama `POST /dags/{dag}/clearDagRuns`
(`dag_run.py:371-476`, `BulkDAGRunClearBody`), sempre com a URL `~` e o `dag_id` de cada entrada
(`ui/src/queries/useBulkClearDagRuns.ts:91-102`). A autorização é por entrada
(`requires_access_dag_run_clear_bulk`, `security.py:1141-1164`: PUT/RUN no `dag_id` da entrada ou no
da URL), o handler tem dois 400 (entrada sem `dag_id` com URL `~`; entrada divergente da URL) e a
resposta é `DAGRunCollectionResponse`; a nota do corpo vale para todos os runs. O handler compartilha
a sessão, então um 404 no meio não deixa runs anteriores limpos (`utils/session.py:32-48`).
Decision: `crates/airflow-dags::bulk_clear` pré-valida run e Dag de todas as entradas (404 com as mensagens de
`get_dag_run_and_dag_for_clear`), limpa cada uma com o corpo interno já provado do clear de um run
(`only_failed=false` explícito, `reset_dag_runs=true`), aplica a nota e devolve a coleção. O glue
`POST /clearDagRuns` roda a autorização por entrada antes do audit (`bulk_clear_entities` reproduz
`run.dag_id or dag_id` com `~`/vazio pulados) e só então chama a unidade; `permissions.need` devolve
`Auth` porque só o corpo nomeia os Dags. `bulk_clear_supported` aceita `dry_run=false`, sem
`only_new`/`only_failed`/`run_on_latest_version`, sem seletores de partição, entradas com
`dag_run_id` string e `state` nulo, nota até 1000 chars, e nenhum DAG com mapped; o resto vai ao
proxy.
Consequences: `harness/api/bulk-clear.sh` (scheduler parado) compara **9 chamadas + 5 dumps**: URL
concreta com duplicata e nota, a URL `~` com `dag_id` por entrada, os dois 400, o 404 que não limpa a
entrada anterior, dry-run/`only_new`/corpo vazio no proxy, o 403 de um Viewer sem escrita (sem linha
de audit) e os dumps de runs/TIs/audit. A prova de nativo para a URL `~` foi feita com o api-server
original parado (200 do front door). Abertos: modo partição (`partition_*`), `only_new`/`only_failed`,
dry-run e `run_on_latest_version` (proxy); uma falha interna no meio do laço pode deixar runs
anteriores limpos (o caminho provado não a produz).

## ADR-084: O dag-processor consome o reparse prioritário

Status: accepted (2026-11-23)
Context: `PUT /parseDagFile` (ADR-076) grava `dag_priority_parsing_request`, mas o dag-processor
nativo nunca lia a tabela — no stack nativo o reparse pedido pelo usuário nunca acontecia. O
original drena a fila no começo de cada loop (`manager.py:645-651,691-704`): reivindica e apaga os
pedidos dos bundles que possui, coloca os arquivos na frente da fila (`frontprio`, sem respeitar
`min_file_process_interval` e sem duplicar) e força o refresh do bundle.
Decision: `store::claim_priority_files` faz `delete … returning` filtrado pelos bundles configurados
(pedido de bundle alheio fica para o mantenedor). `run_once` parseia os arquivos reivindicados antes da
varredura, registra-os em `parsed` e os exclui de `due`, então cada um é parseado uma vez mesmo com
intervalo 0.
Consequences: `harness/dagproc/priority.sh` insere um pedido para `canary` e um para um bundle
inexistente e compara 5 fatos (fila só com o pedido alheio, `last_parsed_time` avançado, 1 versão de
canary, 122 versões no total, mesmo hash). O modo original espera o dag-processor da stack drenar; o
nativo roda `airflow-dagproc --num-runs 1`. A suíte vai a 57 passos; o passo custa ~3 min porque o
processo nativo, sem estado, reparseia o seed inteiro. Abertos: callbacks e deadline (U6), que
continuam sem consumo nativo.

## ADR-085: Filtros de `/assets/events`

Status: accepted (2026-11-23)
Context: o ADR-080 deixou `/assets/events` nativo só para `source_dag_id`/`source_run_id`, com o
resto no proxy. A UI usa mais: a aba Asset Events da TI passa `source_task_id`/`source_map_index`/
`source_task_instance_id` (sem eles a aba mostrava todos os eventos do run), a busca avança para
`name_pattern`/`name_prefix_pattern` e o overview/metrics usa `timestamp_gte`/`timestamp_lte`
(`pages/TaskInstance/AssetEvents.tsx:94-105`, `pages/Dag/Overview/Overview.tsx:102-108`). O
reference aplica ainda `asset_id`, `partition_key`, `extra` e os quatro bounds de timestamp
(`routes/public/assets.py:298-345`).
Decision: `upstream_events::Params` ganhou os filtros e `asset_events` monta o WHERE com
`QueryBuilder` (count e lista com o mesmo join em `asset`). `_SearchParam` (ILIKE, `|` OR, `~`→`%`)
e `_PrefixPatternParam` (strip da pontuação final, range `>= lower`/`< bumped`, `substr`) foram
portados; `extra` usa `extra::jsonb @> $n::jsonb`. `asset_events_supported` decide o nativo: chaves
da lista, UUID canônico/32 hex e datas RFC3339/naive; `partition_key_regexp_pattern` (o reference
roda sob `[api] regexp_query_timeout`) e valores inválidos de UUID/data ficam no proxy para
preservar o 422 do pydantic. O filtro por Dag legível continua no proxy (ADR-080).
Consequences: `harness/api/upstream-events.sh` compara agora **27 chamadas** (as 10 anteriores + 17
de filtro: task/map_index/TI, asset, partição, `|`/`~`/prefixo de nome, `extra`, os bounds de
timestamp, os 422 de `extra`/UUID/data e a regex no proxy); tudo byte a byte. A suíte segue com 57
passos.

## ADR-086: Backfills: leitura por id, dag_runs e ciclo de vida

Status: accepted (2026-11-23)
Context: o ADR-060 tornou nativa só a lista de backfills; `GET /backfills/{id}`,
`GET /backfills/{id}/dag_runs` e `PUT .../pause|unpause|cancel` continuavam no proxy. A autorização
dessas rotas não é o recurso `Backfills`: `requires_access_backfill` (`security.py:565-640`) lê o
`dag_id` da query (lista) ou da linha do backfill (id no path) e exige GET/PUT em `DAG RUN` daquele
Dag; id ausente responde 404, e para escrita um leitor do Dag recebe 403. O `Need::Resource
("Backfills")` da lista era mais permissivo que o reference (um papel com `can_read Backfills` e sem
o Dag lia backfills alheios) e o `dag_id` da lista só existe na query.
Decision: `airflow-ops::backfills` ganhou `backfill`, `backfill_dag_id`, `backfill_dag_runs` (ordem
default `sort_ordinal` + PK, `dag_run` left join), `set_paused` e `cancel` (pausa commitada, falha
os runs `queued` do backfill, grava `completed_at`). `permissions.need` devolve `Auth` para
`/api/v2/backfills` e o glue autoriza: a lista pela query `dag_id` (`~` = semântica de lista), as
rotas por id pelo `dag_id` da linha (404 quando não existe ou não é legível; 403 para escrita de
quem só lê); um id que o parser rejeita cai na autorização de lista e depois no 422 do path. O
`action_log` das escritas roda **antes** da autorização, como o `action_logging()` do reference.
Consequences: `harness/api/backfills.sh` cria o backfill pelo original (proxy), para o scheduler, e
compara **18 chamadas + 2 dumps**: lista/página, detalhe, `dag_runs`/página/ordem inválida, o Viewer
(200 no detalhe, 403 no pause), pause/unpause/cancel, os 409 de concluído, os 404, `-1`/`nope` (422)
e as linhas de audit (incluindo as de 403/404/409, com o usuário do token). A suíte vai a 58 passos.
Abertos: `POST /backfills` e o dry-run (proxy) e o processamento dos backfills pelo scheduler
nativo.

## ADR-087: Imagem e compose do stack Rust

Status: accepted (2026-11-23)
Context: o ADR-001 exige `docker-compose.yaml` com os mesmos serviços, portas, env, volumes e
healthchecks equivalentes; o ADR-019 mantém CPython no dag-processor/worker/triggerer para parse e
execução. O dev é macOS arm64 e a imagem precisa ser Linux. Os binários são `run-original-stack`,
`airflow`, `airflow-scheduler`, `airflow-worker`, `airflow-triggerer` e `airflow-dagproc`.
Decision: `Dockerfile` multi-stage. `rust:1.99-bookworm` compila os cinco crates com
`CARGO_TARGET_DIR` compartilhado e `--locked`; a imagem final é `apache/airflow:3.4.0` (mesmo
Python/Airflow/providers) com os binários em `/usr/local/bin`, o CLI Rust em
`/home/airflow/.local/bin/airflow` (sombreia o console script; healthchecks usam o Rust), o child do
dag-processor em `/opt/airflow/scripts/dagproc_child.py` e `/opt/airflow/ui-dist` apontando para o
dist do pacote. `docker-compose.yaml` espelha o original; o init roda o `db migrate` Rust, depois o
`python3.13 -m airflow db migrate` (o FAB semeia roles/permissões/pool — o dump Rust é só schema) e
o `python3.13 -m airflow users create` (`users create` ainda é fallback da CLI original). O front
door inicia o api-server Python **no próprio container** como fallback dos 0,5% não nativos via
`RUST_ORIGINAL_COMMAND` (o harness continua com `scripts/run-original-stack.sh`). O workdir do
dag-processor é `/tmp/airflow-dagproc` (o diretório da imagem pertence a 50000 e o container roda
com `AIRFLOW_UID`); `USER`/`LOGNAME=airflow` existem para o filho Python, que não tem entrada em
`/etc/passwd` para o UID do host.
Consequences: uma imagem; o stack Rust usa a porta 8080, então roda no lugar do original.
`harness/stack/rust.sh` constrói, sobe, espera os 7 healthchecks, dispara o canário e compara as
TIs: `run=success`, `flaky` falha em `try=1` e passa em `try=2`, `deferrable` passa pelo triggerer.
O passo fica fora do `all.sh` serial (≈8 min e conflito de porta com a stack de referência); é o
gate de release/empacotamento. Abertos: `users create` nativo na CLI, um seed SQL para o FAB
(eliminando o migrate Python) e `flower`/`airflow-cli` nos profiles originais.

## ADR-088: O `db migrate` Rust semeia o FAB e o pool default

Status: accepted (2026-11-23)
Context: o ADR-087 fez o init rodar o `python3.13 -m airflow db migrate` só para o FAB criar as
roles/permissões e o `slot_pool`; o `db migrate` Rust (ADR-020/026) cria o schema e carimba o head,
mas o dump `schema.sql` não tem dados. Num banco fresco sem `slot_pool` o scheduler não enfileira
nada (`queue_scheduled` lê a capacidade do pool) — foi o que travou o primeiro smoke.
Decision: `crates/airflow-db/assets/fab_seed.sql` (extraído do `crates/airflow-db/seed.sql` canônico: `ab_permission`,
`ab_view_menu`, `ab_permission_view`, `ab_role`, `ab_permission_view_role` e `slot_pool`; sem
`ab_user`/`ab_user_role`, que o init cria) entra na mesma transação do schema e do stamp. Os blocos
são `COPY … FROM stdin` (protocolo de cliente, não SQL), então `seed_fab` os envia por
`copy_in_raw` e move as sequências com `setval`; o dump termina com `search_path` vazio, então o
`set local search_path = public` precede o seed/stamp. O init do `docker-compose.yaml` volta a ser só
Rust: `airflow db migrate` + `airflow users create`.
Consequences: um banco criado pelo `db migrate` Rust já tem as 5 roles, as 959 permissões e o
`default_pool`; o `users create` nativo encontra o `Admin`; o `docker-compose.yaml` não chama mais o
migrate Python. Prova: o migrate num banco scratch (5 roles, 1 pool, head `b4f1a7d2c903`, 959
permission views) e o smoke do stack empacotado num volume novo (canário `success`). A paridade de
schema não muda (o seed é dado). Abertos: `users create` com role inválida ainda cai no CLI
original (que imprime a lista de roles).

## ADR-089: O dag-processor executa os callback requests

Status: accepted (2026-11-23)
Context: o dag-processor do reference busca as rows de `callback` (`manager.py:708-761`), agrupa por
arquivo e roda `_execute_callbacks` (`processor.py:343-470`) — callbacks de DAG e de task, com o
contexto reconstruído do `context_from_server`. O stack nativo ignorava a tabela, então callbacks de
DAG nunca rodavam, mesmo quando um scheduler/worker original os criava num stack misto.
Decision: `store::claim_callbacks` reivindica e apaga as rows `type='dag_processor'` dos bundles
conhecidos (ordem `priority_weight desc`, limite `max_callbacks_per_loop`), decodificando o envelope
`ExtendedJSON` (`data #>> '{__var,req_class}'` / `'{__var,req_data}'`). O `run_once` agrupa por
`(bundle, filepath)` e roda o child `--callbacks`, que reconstrói o `BundleDagBag` e os requests
(`from_json`) e chama o `_execute_callbacks` do próprio reference. O harness
`harness/dagproc/callbacks.sh` cria a row pelo `DatabaseCallbackSink` (o envelope correto) e compara
o efeito de um DAG de prova com `on_success_callback`: o arquivo
`cb_1|success|['dag', 'reason', 'run_id']` em `/opt/airflow/logs`, a row apagada e o DAG parseado.
Consequences: a execução é nativa e fiel (o contexto é o do reference). A suíte vai a 59 passos.
Abertos: a **criação** das rows pelo scheduler nativo (`DagRun.produce_dag_callback` com o
`context_from_server` — os datamodels da Execution API); os callbacks de task/email já passam pelo
child, mas as rows também só nascem do scheduler/executor original; e o deadline.

## ADR-090: O scheduler nativo cria os callbacks de DAG

Status: accepted (2026-11-23)
Context: o ADR-089 executava as rows, mas o scheduler nativo não as criava — callbacks de DAG só
rodavam num stack misto. O reference produz o `DagCallbackRequest` no `DagRun.update_state`
(`models/dagrun.py:1358-1405`) quando o run vira success/failed/deadlock, com o `context_from_server`
(os datamodels da Execution API `DagRun`/`TaskInstance`) e o `last_ti` (o TI que terminou por último,
`_build_callback_last_ti`); o scheduler envia pelo `DatabaseCallbackSink`.
Decision: `update_run_state` chama `produce_dag_callback` na transição para success/failed: lê os
flags `has_on_success_callback`/`has_on_failure_callback` do `serialized_dag`, o
`relative_fileloc`/`bundle_name` do `dag`, o run e o `last_ti` (o último TI success/failed por
`end_date`), monta o `DagCallbackRequest` (os datamodels da Execution API, com a região sentinela →
`null` e o `map_index` público = `region_index`; `bundle_version`/`version_data` do run) e insere a
row com o envelope `ExtendedJSON`. Uma falha na criação é logada e não derruba o scheduler
(`SJR:1911-1915`). O harness `harness/scheduler/callbacks.sh` compara o contexto do callback entre a
stack original e a all-native (scheduler + worker + Execution API + triggerer + dag-processor).
Consequences: um run success/failed com callback de DAG produz a row e o dag-processor nativo a
executa; o contexto (chaves/valores do `get_template_context`) bate. A suíte vai a 60 passos.
Abertos: os callbacks de task/email (o child já os executa; as rows nascem do executor original), o
deadlock/timeout do run nesses caminhos e as regiões mapeadas (o `map_index` público usa
`region_index`; o resolver de regiões do reference não está portado).

## ADR-091: O scheduler respeita os backfills

Status: accepted (2026-11-24)
Context: a API de backfills (ADR-086) cria o `Backfill` + as rows `backfill_dag_run` e os DagRuns
(`dag.create_dagrun`, pelo proxy do create); o scheduler nativo iniciava qualquer run `queued` sem
olhar `backfill.is_paused`/`backfill.max_active_runs` e nunca gravava `completed_at`.
Decision: `start_queued_runs` virou o candidato do `get_queued_dag_runs_to_set_running`
(`models/dagrun.py:812-900`: as junções com `backfill`/`backfill_dag_run`, o filtro de pausa, a
contagem por `(dag_id, backfill_id)` e a ordem `sort_ordinal`/`last_scheduling_decision`/`run_after`,
limitado por `[scheduler] max_dagruns_per_loop_to_schedule`) mais o laço do `_start_queued_dagruns`
(`SJR:3179-3273`): cada run é iniciado individualmente, re-checando o `max_active_runs` do backfill
(ou o da Dag) contra o contador em memória. `mark_backfills_complete` (`SJR:2678-2710`) grava
`completed_at`/`updated_at` quando o backfill tem associação (ou passou dos 2 min) e não tem run
`queued`/`running`.
Consequences: `harness/scheduler/backfills.sh` cria um backfill de 3 dias com `max_active_runs=1`,
pausa o backfill antes de despausar a Dag e compara a pausa (3 `queued`), os 3 runs `success`, as
associações e o `completed_at` entre a stack original e a all-native; idêntico. A suíte vai a 61
passos. Abertos: `reprocess_behavior`, o `prev_dagrun_dep` do backfill e o
`exceeds_max_non_backfill` (o create/dry-run do backfill foi para Rust no F10c).

## ADR-092: O scheduler cria os callbacks de task mortas por heartbeat

Status: accepted (2026-11-24)
Context: o `_purge_task_instances_without_heartbeats` do reference (`SJR:4120-4170`) cria o
`TaskCallbackRequest` (o `ti` da Execution API + o `TIRunContext` com o `dag_run`/o `max_tries`) e o
`EmailRequest` quando a task tem email, antes do `handle_failure`; o scheduler nativo só falhava a
TI, então o `on_failure_callback`/`on_retry_callback` da task não rodava quando o worker morria.
Decision: `purge_tasks_without_heartbeats` monta o `TaskCallbackRequest` na mesma transação do
`handle_failure`: o `ti` (a região sentinela → null, o `map_index` = `region_index`), o
`task_callback_type` (`up_for_retry` quando `try_number <= max_tries`, senão `failed`), o
`context_from_server` (`dag_run`/`max_tries`/as listas vazias) e o envelope `ExtendedJSON`; o
`run_json`/o `ti_json`/o `isoformat_z` viraram helpers compartilhados com o callback de DAG. O
`EmailRequest` fica num gap nomeado (o `send_email` não está no child).
Consequences: `harness/scheduler/task-callbacks.sh` roda uma task `sleep 600` com
`on_failure_callback`, para o worker, recua o `last_heartbeat_at` e usa o `queued_by_job_id` do
scheduler; compara o contexto do callback, a TI `failed`, o run `failed` e as rows entre o original e
a all-native; idêntico. A suíte vai a 62 passos. Abertos: o `EmailRequest`, o `fail_fast` e as
regiões mapeadas (o `map_index` público usa `region_index`).

## ADR-093: `clearPartitions` para `run_id`/`partition_key`

Status: accepted (2026-11-24)
Context: a rota `POST /dags/{dag}/clearPartitions` (`dag_run.py:480-510`) zera o `partition_key`/o
`partition_date` dos runs selecionados (`models/dagrun.py:2914-3060`); o date-window usa o timetable
e o `clear_task_instances=true` usa o `clear_task_instances_for_runs`.
Decision: o glue aceita `run_id` XOR `partition_key`, sem o date-window e com
`clear_task_instances=false` (o default); `clear_partitions` valida a Dag (o 404 `The Dag with ID:
`{id}` was not found`), seleciona os runs por `order by partition_date, run_id`, pula os já limpos,
reseta os campos (fora do dry-run) e devolve os counts (`task_instances_cleared` 0). Os outros
shapes (o date-window, o `clear_tis=true`, os 422 do pydantic) vão ao proxy. A autorização é PUT/RUN
(`permissions.need`) e o audit grava `clear_dag_run_partitions`.
Consequences: `harness/api/clear-partitions.sh` compara 15 chamadas + 2 dumps (o dry-run, o real, o
`partition_key`, o idempotente, o run inexistente, o date-window seco/com TIs, o clear-tis, o
date-window real, os 422 de seleção/extra e o 404 da Dag inexistente) e os campos/audit; idêntico. O
date-window usa o `Timetable::localize_partition_datetime` (o wall-clock reinterpretado no timezone
do cron) e o `clear_task_instances=true` reusa o `clear` nativo por run; a suíte vai a 63 passos.

## ADR-094: O diff de versões da Dag no Rust

Status: accepted (2026-11-24)
Context: `GET /dags/{dag}/dagVersions/diff` (`routes/public/dag_versions.py:56-163`) compara o
estado observado de duas versões (`serialization/dag_version_diff.py`, diff schema v1): canonicaliza
os payloads (defaults de Dag/operador, `client_defaults`, params legados, `__version` fora), anda a
árvore, agrega os campos fora das allowlists em `custom_fields`, mascara os ids na visão sem valores,
conta `occurrence_count`, trunca por `max_changes` e faz os digests SHA-256; os valores só saem para
quem pode ler o `DAG Code`.
Decision: `crates/airflow-dags/src/dag_version_diff.rs` porta o motor inteiro para os payloads `__version` 3
(e 2, que só sobe a versão): os defaults de `schema.json` (Dag: 5, operador: 42), os renomes legados,
os `timedelta`/`datetime`, as datas herdadas, os params ordenados, as listas-chave (tasks,
dag_dependencies, tags, allowed_run_types), a gramática de `task_group`, as categorias/impactos e o
coletor com a mesclagem da visão redigida. `models/dag_version.py:266-411` dá a busca das versões, o
`serialized_dag_missing`, o `serialized_dag_decode_failed` (só o caminho comprimido) e o
`deadline_alert_missing`; a proveniência (`bundle_name`/`bundle_version`/`version_data`) entra como
`/provenance` e o `values_status` vem do `Entity::Code` do FAB.
O port Rust cobre também `__version` 1 (conversão dataset→asset, `schedule_interval`/timezone em
timetables compatíveis), a subida 2→3, `client_defaults`/tasks mapeadas (fold do `partial_kwargs`)
e rows comprimidas (pelo decodificador compartilhado `airflow_db::decode_compressed_payload`) ou guardadas como string; o precheck `unavailable_native` saiu e payloads
inválidos respondem nativamente `serialized_dag_decode_failed`/`canonicalization_failed`. O
`EmailRequest` fica fora, como no ADR-092.
Consequences: `harness/api/dag-version-diff.sh` cria duas versões reais da `diff_probe` (com um
`TaskGroup`; a versão 1 é pinada por uma run porque uma versão sem TI é reescrita em vez de
versionada), mexe na proveniência e compara 28 chamadas: admin (valores+digests), papéis sem `DAG
Code` (redigido/mesclado), `max_changes` (valores e redigido), a ordem inversa, os 4 shapes
`unavailable` (versão 4, versão ausente, Dag não-objeto, payload sem row), versão 2, v1 (com
`timetable` e com `schedule_interval`), `client_defaults` (vazio e com tasks), row comprimida e
comprimida inválida, row ausente e os 404/400/422; idêntico. As referências de deadline guardadas
como UUID são resolvidas pelas rows `deadline_alert` (`_get_serialized_diff_data`), inclusive o
`deadline_alert_missing`. Abertos: nenhum shape de proxy nomeado.

## ADR-095: As extra links vêm de um child Python por request

Status: accepted (2026-11-24)
Context: `GET /dags/{dag}/dagRuns/{run}/taskInstances/{task}/links`
(`routes/public/extra_links.py:65-131`) resolve a TI (o `TaskScopeDep`/as regiões), a versão pinada e
o operador, e devolvem `task.extra_links`/`task.get_extra_links(ti, name)` — o link mora no código
Python do operador (ou num plugin global), não no payload serializado. O api-server nativo não tem
Python in-process.
Decision: `scripts/extra_links_child.py` reproduz a rota com o `DBDagBag`, o `resolve_task_scope` e o
`TaskCoordinateResolver` do reference, num processo por request; o corpo é um JSON no stdin e a
resposta uma linha no stdout (o sucesso já é o `ExtraLinkCollectionResponse`). O app Rust (a) valida
`try_number`/`map_index`/`region_id`/`region_index` como o pydantic, (b) spawna
`RUST_API_CHILD` (`python3.13 /opt/airflow/scripts/extra_links_child.py` na imagem,
`.venv/bin/python scripts/extra_links_child.py` no harness) e (c) relaya os 200 e os 400/404/409/500
do child. Sem `RUST_API_CHILD` a rota vai ao proxy; `core.multi_team` fica no child.
Consequences: `harness/api/extra-links.sh` compara um operador com link XCom (`Probe`), um link sem
XCom (`Null` → null), uma task sem links, as coordenadas ausentes, a run/a Dag inexistentes e os
422/400 das queries; idêntico. A suíte vai a 65 passos e o stack empacotado foi revalidado (7 healthchecks +
canário `success`, com o child copiado para a imagem). Abertos: os links de plugins globais só
existem se o `plugins/` estiver montado no processo do child; as regiões mapeadas usam a mesma
resolução do reference.

## ADR-096: O create de backfill e o dry-run nativos

Status: accepted (2026-11-24)
Context: `POST /backfills` (`routes/public/backfills.py:280-360`) cria a row `backfill`, um DagRun
`backfill`/`BACKFILL` `queued` por tick com as TIs, as rows `backfill_dag_run` (inclusive
`already exists`/`in flight` no `reprocess_behavior="none"`) e o `dry_run`
(`:378-405`) devolve os ticks sem escrever; `models/backfill.py:328-410,664-790` valida as datas, o
`depends_on_past`, o `allowed_run_types` e a unicidade de backfill ativo.
Decision: `crates/airflow-ops/src/backfill_create.rs` porta o body completo do `BackfillPostBody` com
os erros 400/422 do pydantic (incluindo chaves reservadas de `dag_run_conf`), o `allowed_run_types`
da row `dag`, a contagem de backfills ativos, o run id `backfill__<run_after.isoformat()>`,
`dag_run_conf`, `drain_dag`, `run_on_latest_version`, linhas particionadas/dry-run e a criação das
TIs pelo `dags_write::create_task_instances` numa única transação (`backfill` + `backfill_dag_run` +
`dag_run`), serializada por Dag com `pg_advisory_xact_lock` (sem lock da row `dag`) e com savepoint
por run não particionado para colisões do scheduler (`in flight`). Erros 55P03 respondem o 503 do
reference. O reprocess de run finished reaproveita o motor compartilhado
`airflow-dags::clear::clear_selected` (a extração do loop do `clear()` do main, mantendo
`serialized_tasks` dobrando `client_defaults.tasks`, `definition_version`, carriers de
`task_carrier.rs`, `executor_config` armazenado preservado na mesma versão e
`recalculate_queued_at_deadlines` dentro do `touch_run`) só quando ele reproduz o shape exatamente,
avaliado nas tasks efetivas (`tasks.rs::effective_task` dobra `client_defaults.tasks`/defaults de
config e os relativos de `priority_weight`): `run_on_latest_version=false`, sem mapped/loop/unported,
versão do run sem compressão e igual a `_version_from_dag_run`, e toda task da Dag do run com
`is_stub` ausente/false, `_operator_name` ausente/igual a `task_type`, `weight_rule` ausente ou em
`absolute`/`downstream`/`upstream` (null incluso no proxy), `retries` inteiro e `executor_config`
não vazio só quando a TI tem versão igual a `definition_version` e bytes armazenados (mesma versão
preserva os bytes; mudança de versão/sem bytes vão ao proxy). Os demais shapes de
reprocess-of-existing-finished-run vão ao proxy depois de rollback explícito da transação
(follow-up, sem depender de #234): `run_on_latest_version=true`, mapped/loop/unported, `is_stub=true`,
`_operator_name` diferente de `task_type`, `weight_rule` fora dos três nomes ou null (em 3.4.1 null é
`absolute`), `retries` não inteiro, `executor_config` em versão diferente ou sem bytes armazenados,
versão do run diferente/comprimida/ausente ou task row ausente da Dag serializada. O dry-run de
reprocess não inspeciona shape de clear e responde sempre nativo. Os timetables built-in usam
`Timetable::run_infos_between`
(`3a1f0ec`), incluindo `CronPartitionTimetable` e wrappers `AssetOrTimeSchedule`/`AssetAndTimeSchedule`
com inner recursivo; custom/plugin rodam no child limitado `scripts/backfill_timetable_child.py`
(um spawn por request, zero para built-ins; `RUST_API_BACKFILL_CHILD` unset usa proxy). O
`action_logging` grava `create_backfill` uma vez (o dry-run não grava) e o `triggering_user_name` é
o `get_display_name` do FAB.
Consequences: `harness/api/backfills-create.sh` (scheduler parado) compara **40 chamadas** e **19
blocos de dump** (backfill, associações, runs, TIs, audit, drain, reprocess, per-task com
priority_weight/pool/queue/version, version change com pesos/retries não default, parse com
`AIRFLOW__CORE__DEFAULT_TASK_RETRIES`/`AIRFLOW__OPERATORS__DEFAULT_QUEUE`, `executor_config`
plain-dict com valor unpickled, dry-run de reprocess nativo, proxy mapped, race savepoint, parallel
200/409, custom, partition, compressed), com fallback log contendo só os dois proxies intencionais
de reprocess (nenhuma linha de dry-run) e spawns do child (0 built-in, 1/request custom, incluindo
wrappers Asset*Schedule); idêntico. `clear-run.sh` e `bulk-clear.sh` seguem idênticos depois da
extração do `clear_selected` (incluindo `deadline_time` recalculado no `touch_run`).
Abertos: o reprocess-of-existing-finished-run fora do motor de clear compartilhado (follow-up) e as
rows de `Deadline` de um run (o bloco do deadline segue adiado).

Divergence: the reference checks for an active backfill with no lock, so two concurrent creates for
one Dag can both succeed there; here one of them answers 409 (`harness/api/backfills-create.sh`
asserts both).

## ADR-097: A serialização dos deadline alerts é nativa

Status: accepted (2026-11-25)
Context: o `SerializedDagModel.write_dag` reescreve as definições inline de `dag.deadline` para UUIDs
de `deadline_alert` antes do hash (`serialized_dag.py:413-513,657-821`), reusando os UUIDs quando as
definições (reference/interval/callback) batem para o hash não mudar a cada parse; o writer nativo
recusava qualquer documento com deadlines.
Decision: `crates/airflow-serialized/src/port.rs` porta o plano: os `DeadlineAlert` armazenados são comparados
por definição, os UUIDs existentes são reusados na lista do payload (com `name` updates) e, quando
não há reuso, UUIDs v7 novos são gerados; um update in-place recria as rows do `serialized_dag` e uma
versão nova gera UUIDs novos (as rows antigas não são compartilhadas). O `Outcome::UnsupportedDeadline`
e o skip do dagproc saíram.
Consequences: `harness/dagproc/daemon.sh` reusa os alerts do seed e fecha 122 dags/122 hashes/122
versões/0 diferenças sem o "skipped". Abertos: as rows `Deadline` de cada run (as referências
`DagRunQueuedAt`/`LogicalDate`/`Fixed`/`AverageRuntime`), o `handle_miss` do scheduler e os callbacks
`AsyncCallback` no triggerer/`SyncCallback` no executor.

## ADR-098: As rows de Deadline dos runs e o `handle_miss` do scheduler

Status: accepted (2026-11-25)
Context: `DagRun.create_dagrun` cria uma `Deadline` por alerta do tipo DagRun
(`serialization/definitions/dag.py:744-860`): as referências `DagRunQueuedAt`,
`DagRunLogicalDate`, `FixedDatetime` e `AverageRuntime`, o `Callback` (triggerer/import_path ou
executor/import_path, `state=scheduled`) e o `deadline_time`; o scheduler varre os vencidos e
`Deadline.handle_miss` (`models/deadline.py:160-330`) marca `missed`, grava o contexto no callback e
enfileira o triggerer (`Trigger` do `CallbackTrigger`) ou deixa o executor `pending`.
Decision: `crates/airflow-dags/src/deadlines.rs` cria as rows nos quatro caminhos de criação de run (API
trigger/materialize, scheduler, execution trigger e backfill) e avalia as quatro referências
(intervalo timedelta/Variable); `crates/airflow-scheduler/src/deadlines.rs` processa os vencidos: o contexto
do callback (o `DAGRunResponse` + o deadline) no `ExtendedJSON` do `data`, o `missed`, o
`state=queued` com o `Trigger` (`kwargs` Fernet/plain) para o triggerer, ou `pending` para o executor.
Consequences: `harness/api/deadlines.sh` (4 referências + callbacks + o Dag sem deadline) e
`harness/scheduler/deadlines.sh` (missed/queued/trigger/contexto decifrado) são idênticos ao
original. A suíte vai a 70 passos. Abertos: `reprocess_behavior`/drain/partições seguem no proxy; o
executor usa o child do scheduler (ADR-099).

## ADR-099: A execução dos callbacks do deadline

Status: accepted (2026-11-25)
Context: o triggerer referencia `CallbackTrigger` (`triggers/callback.py`), que emite `running` e
depois `success`/`failed`; o `Callback.handle_event` grava o estado/o `output` e limpa o trigger. O
executor agenda os `ExecutorCallback` `pending` e o worker roda o callback síncrono via
`callback_supervisor.execute_callback`.
Decision: o triggerer nativo continua o child até o evento terminal quando o trigger tem callback
(`callback_event`), grava `state`/`output` e limpa o `trigger_id`; `submit_failure`/o fim sem evento
marcam o callback `failed`. O child do triggerer passou a importar
`airflow._shared.module_loading` (o caminho antigo não existe no 3.4.0). O callback **executor** roda
num child do scheduler (`scripts/executor_callback_child.py`): o scheduler pega os `pending`, marca
`queued` e roda o callable com o contexto, gravando `success`/`failed` e a mensagem de erro do
reference. Isso difere do roteamento pelo executor/Celery (um executor único, sem JWT/queue), e está
nomeado como divergência.
Consequences: `scripts/{deadline,executor}_trigger_probe.sh` provam os dois caminhos (o triggerer
assíncrono grava o contexto e `success|probe-ok`; o executor grava `success|-`). A suíte vai a 70
passos. Abertos: o roteamento real pelo executor (JWT/queue/paralelismo) e os callbacks de DAG
(`UNUSUAL_MODULE_PREFIX` via bundle) no child do executor.

## ADR-100: `/plugins` e `/providers` nativos com um child de metadados

Status: accepted (2026-11-25)
Context: as duas listas são definidas em Python (`plugins_manager.get_plugin_info()` e
`ProvidersManager().providers`), inclusive caminhos/origens e versões do ambiente; o front door
ainda as mandava ao proxy (o fallback de ~0,5% do corpus HTTP).
Decision: `scripts/metadata_child.py` reproduz as rotas (`routes/public/plugins.py:33-62` e
`providers.py:31-51`) com a paginação `fallback_page_limit`/`maximum_page_limit`, a validação
por plugin e o `_provider_mapper`; o app valida `limit`/`offset`, exige o view `Plugins`/`Providers`
do FAB e relaya o corpo. O child roda **no ambiente do api-server**: no harness o
`run-rust-server.sh` injeta o script via `docker compose exec` no container original; na imagem o
`docker-compose.yaml` usa `python3.13 /opt/airflow/scripts/metadata_child.py`. Com `core.multi_team`
a rota vai ao proxy (o filtro por time não está no child).
Consequences: `harness/api/plugins.sh` compara as listas completas, a paginação, o `Viewer` 403 e
os 422 de query; idêntico. A suíte vai a 71 passos. O replay HTTP fechou **387/387 com fallback
0%** (antes 385/387 por causa do header `Vary`; o `json_response` agora o anuncia para corpos ≥1024,
como o `GZipMiddleware`).

## ADR-101: os dry runs do patch de TaskInstance são nativos

Status: accepted (2026-11-26)
Context: `PATCH …/taskInstances/{task_id}/dry_run` e `/{map_index}/dry_run` reusam o corpo e a
seleção do patch normal, mas não gravam: a resposta são as linhas selecionadas/afetadas com os
valores ainda no banco (`routes/public/task_instances.py:1460-1520`). O patch normal já era nativo.
Decision: a rota entra no mesmo handler com `dry_run`, que aplica note/estado dentro da transação,
faz rollback e lê de volta as ids que seriam alteradas; o audit só é gravado no patch normal (o
decorator `action_logging()` não existe no dry run). `use_update_mask`/`map_index` seguem o patch
normal e o `region_id`/`region_index` continuam 501 (loops).
Consequences: `harness/api/task-instance-dry-run.sh` compara 14 blocos (dry/normal, downstream,
map path, 422/404/403 e audit); idêntico. A suíte vai a 71 passos.

## ADR-102: `GET …/dagRuns/{run}/wait` nativo com NDJSON

Status: accepted (2026-11-26)
Context: a rota experimental (`routes/public/dag_run.py:878-953`) responde NDJSON, valida `interval`
com pydantic, autoriza RUN e faz um segundo check de XCom só quando `result` é pedido; cada linha é
`json.dumps` de `{"state": …}` e, ao terminar, `{"state": …, "results": {task_id: valor}}`
(`services/public/dag_run.py:258-361`).
Decision: o handler Rust valida `interval` (>0, obrigatório) e repete os 422 do pydantic; carrega as
permissões FAB para o 403 específico de XCom antes do 404 (como o reference); resolve a run e
transmite as linhas por um canal tokio com `Body::from_stream`. Os resultados leem `xcom_v2` da
tentativa corrente (`working_set`), filtram `dag_result` quando nenhum `result` é nomeado e agrupam
mapped em lista. Ficam nomeados: o 409 de task em loop (o stack não modela a árvore de task groups
do reference para essa checagem) e o produto ambíguo (regiões dinâmicas).
Consequences: `harness/api/dag-run-wait.sh` compara a run parada (3 linhas), os 422/404, o 403 de
XCom antes do 404, a run terminada com/sem `result`, a ordem das tasks, o Viewer e os headers (23
blocos); idêntico. A suíte vai a 72 passos.

## ADR-103: `PATCH …/taskGroupInstances/{group}` nativo

Status: accepted (2026-11-26)
Context: o patch de grupo (`routes/public/task_instances.py:1345-1440`) aplica o mesmo corpo a todas
as tasks do grupo; a pertinência vem da árvore serializada `dag.task_group` (children
`["operator", id]`/`["taskgroup", grupo]`, prefixo do pai em `group_id`) e o estado usa o
`set_task_group_state` (409 "All task instances …", clear dos downstream failed).
Decision: `crates/airflow-dags/src/task_instance_patch.rs` ganhou `patch_task_group`, que resolve os task ids
da árvore serializada, seleciona as TIs da run, aplica note antes do estado e reusa
`candidates`/`set_states`/`clear_failed_downstream`. O dry run devolve as linhas que seriam
alteradas sem gravar; a resposta normal devolve as alteradas. A resposta repete o detalhe do
reference em que um note recém-criado aparece `null` quando não houve commit de estado antes do
reload (o `populate_existing` descarta a relação não-flushada). Ficam nomeados: `region_id`/
`region_index` e loops (501), `include_future`/`include_past` (501) e os listeners.
Consequences: `harness/api/task-group-patch.sh` sobe um fixture com grupo aninhado e compara 19
blocos (404s, note, 409, dry run, upstream/downstream, update_mask, 422, Viewer e audit);
idêntico. A suíte vai a 73 passos.

## ADR-104: `VariableInterval` resolve a Variable cifrada

Status: accepted (2026-11-26)
Context: o `SerializedVariableInterval.resolve` lê `Variable.get(key)` (segredos/metastore,
decriptando quando `is_encrypted`), faz `int(value)` e `timedelta(seconds=…)`
(`serialization/definitions/deadline.py:337-363`); qualquer erro só pula aquele alerta
(`serialization/definitions/dag.py:800-860`).
Decision: `crates/airflow-dags/src/deadlines.rs` lê `val`/`is_encrypted`, decripta com
`airflow_fernet::decrypt` e `[core] fernet_key`, interpreta o texto como `Variable.get` faria
(`json.loads` ou o texto cru) e aplica o `int()` do Python (trunca floats, aceita `_`/espaços em
strings) com o limite do `timedelta`. Variável ausente, valor inválido, decriptação falha ou valor
fora do range pulam o alerta, como o `except` por alerta do reference. Fica nomeado: só a row do
metastore é consultada (o backend de env `AIRFLOW_VAR_<KEY>` não).
Consequences: o fixture `deadlines_probe.py` ganhou a DAG `variable_deadline_probe` com três alerts
(variável boa, valor inválido e variável ausente) e o `harness/api/deadlines.sh` cria as variáveis
pela API (cifradas) e compara o delta de 42s, os alerts e o `is_encrypted`; idêntico.

## ADR-105: auto-tasks mapeadas no diff de versões

Status: accepted (2026-11-26)
Context: uma task mapeada fica no payload v3 sem os campos parciais no nível externo; o
`_build_mapped_task_data` do engine (`serialization/dag_version_diff.py:731-780`) reconstrói o
`partial_kwargs` efetivo (defaults de cliente, valores guardados, campos parciais externos e os
schema defaults) antes de comparar. O port recusava qualquer `_is_mapped` (501).
Decision: `dag_version_diff.rs` ganhou a lista `PARTIAL_TASK_FIELDS`
(`SerializedBaseOperator.get_serialized_fields() - SerializedMappedOperator.get_serialized_fields()`)
e o fold do `partial_kwargs` com `encode_partial_field_value`/`normalize_retry_backoff`, mantendo a
ordem de precedência do reference; `_is_mapped` continua explícito e o gate `client_defaults`
(seção v3 legada) saiu com o F10c (`__version` 1 também é nativo).
Consequences: os fixtures `diff_probe_v1/v2.py` ganharam uma task mapeada com `expand` e mudanças
em `partial_kwargs`; `harness/api/dag-version-diff.sh` (28 chamadas, incluindo v1 e
`client_defaults`) continua idêntico, agora exercitando o fold.

## ADR-106: A página de login é a do FAB, servida pelo fallback

Status: accepted (2026-12-03)
Context: o front door respondia `GET /auth/login/` com um form mínimo próprio e `POST /auth/login/`
com um 307; o resultado era uma página sem estilo e, no POST, o 307 reenviava o form para `/`
(405). O reference renderiza o template Flask-AppBuilder com a marca do Airflow em `/auth/login/`,
com CSRF e assets em `/auth/static/*`.
Decision: `/auth/login/` e `/auth/logout` saem do roteador nativo e caem no proxy do api-server
Python de fallback (`RUST_ORIGINAL_COMMAND`, ou o stack de referência no harness), que renderiza o
template real e mantém o fluxo do cookie `_token`. Ficam nativos `GET /api/v2/auth/login|logout`,
`POST /auth/token`, `/ui/auth/me` e `/ui/auth/token`. O proxy reescreve um `Location` do próprio
fallback para caminho relativo, então nenhum redirect vaza `127.0.0.1:<porta>`; o `safe_next` do
login da API aceita URL absoluta apenas com scheme http/https e host:porta iguais aos do request.
Consequences: o HTML de `/auth/login/` é o do reference (o quickstart procura `id="loginbox"`), o
POST termina em 302 e o browser faz GET de `next` (200, SPA), e `harness/api/session.sh` continua
comparando redirects, CSRF, cookie, `/ui/auth/me`, menus e tokens. Ficam abertos: templates de
erro/logout do FAB que o fallback já cobre e a sessão Flask fora do cookie `_token`.

## ADR-107: Paridade funcional com a UI React do Airflow 3.4.0

Status: accepted (2026-12-04)
Context: a UI React do 3.4.0 é a referência de comportamento: 67 entradas de rota, 26 rotas raiz,
7 famílias de entidade, 8 shells aninhados, 129 chaves de query, 22 chaves globais de localStorage
e ~79,7k LOC TS/TSX fora de teste (`docs/research/ui-route-inventory.md`). O pedido dos
mantenedores é paridade funcional com essa UI e um visual "muito, muito próximo", não uma
releitura de UX.
Decision: a UI Dioxus reproduz a UI React do 3.4.0: mesmas telas, ações, dados, estados, textos e
atalhos de teclado. A aparência segue os tokens e as recipes do Chakra 3.37.0 do 3.4.0 (ADR-120,
ADR-121) e é medida pelo gate de ADR-122.
Consequences: qualquer divergência de comportamento ou de aparência é bug, não melhoria;
melhorias de UX ficam fora até existir decisão própria; o custo é medido contra a suíte original,
não contra uma noção de "bom o suficiente".

## ADR-108: UI em Dioxus fullstack 0.7.x

Status: accepted (2026-12-04)
Context: Dioxus 0.7.10 é a última estável (2026-07-30) e 0.8.0-alpha.4 é pré-release; o CLI
`dx` 0.7.11 é patch só do CLI. O modelo fullstack gera dois builds do mesmo pacote (WASM no cliente,
servidor nativo), com SSR, hydration e server functions; `serve_dioxus_application` monta um
`axum::Router`, e o `render_handler` é público. A pesquisa registra armadilhas de 0.7.10: panic de
server function quando há `base_path` (issue #5032), base path fixo em compile-time no release,
`public/` ausente derruba o processo e `use_resource` em SSR causa mismatch de hydration
(`docs/research/ui-dioxus-fullstack.md`).
Decision: a UI nova é um app Dioxus fullstack (SSR + hydration + server functions) na linha 0.7.x
estável, com as libs e o CLI em `=0.7.10` (o `dx` 0.7.11 é patch só do CLI e o guard de versão do
`dx` exige igualdade com as libs). O código Dioxus fica isolado em
`crates/airflow-ui` para conter a migração futura. Não se usa `base_path` do Dioxus; o app é
montado na raiz (ADR-116).
Consequences: sem 0.8 até existir estável; SSR e client compartilham os mesmos crates de
formatação; `public/` e `DIOXUS_PUBLIC_PATH` falham no startup, não em request; o upgrade de
Dioxus é um PR isolado no crate da UI.

## ADR-109: Migração por família de rotas, com fallback de página inteira

Status: accepted (2026-12-04)
Context: a UI tem 26 rotas raiz e 7 famílias de entidade; o `DetailsLayout` é shell comum de Dag,
Run, Task Instance, mapped, group e Task e sempre monta Grid/Graph/Gantt, então ~10 units de detalhe
dependem dele. Um shell Dioxus não hospeda uma tab React no mesmo painel: se `/dags/:dagId` está
portado mas `/dags/:dagId/calendar` não, o único fallback limpo é uma carga de página inteira na
rota React, que traz o próprio shell (`docs/research/ui-route-inventory.md`, traps 2, 6 e 7). Duas
SPAs nas mesmas URLs ficam "grudadas" no documento: navegação interna continua na UI atual até um
full load.
Decision: migrar família de rotas por família de rotas; uma unit de rota é o shell + todas as tabs
navegáveis da família. Rota ou tab ainda não portada cai no React com full page load. Um manifesto
de ownership decide "Dioxus ou React" por prefixo de URL, e o enum `Route` do Dioxus é a lista de
rotas portadas. Nenhuma rota catch-all do Dioxus.
Consequences: não existe shell meio portado; a família só entra no manifesto quando todas as tabs
navegáveis estão portadas ou o fallback de página inteira é aceito; a taxa de fallback (ADR-117)
conta cada full load; links entre UIs usam `<a href>`, não `Link` do Dioxus; a ordem das ondas está
no `MAP.md`.

## ADR-110: Compatibilidade de plugins com uma ilha React permanente

Status: accepted (2026-12-04)
Context: `react_apps` são bundles que esperam `globalThis.React`, `ReactDOM`, `ReactJSXRuntime`,
`ReactRouterDOM`, `ChakraUI` e `EmotionReact` publicados pelo host e renderizam componentes React
com props do host; os destinos são `base`, `dashboard`, `dag_overview`, `task_overview`, `nav`,
`dag`, `dag_run`, `task`, `task_instance` e `asset`. `ui_actions` também executa React, e
`external_views` são iframes. Páginas de plugin inteiras e apps FastAPI de plugin podem ficar no
fallback React sem código novo; slots inline e actions React não
(`docs/research/ui-plugins-and-ui-switch.md`, `docs/research/ui-route-inventory.md` trap 11).
Decision: páginas de plugin inteiras continuam no React pelo fallback; `react_apps` inline e
actions de plugin React rodam numa ilha React 19 + Chakra 3 carregada sob demanda — o único JS
permanente da UI Rust. A ilha nunca renderiza no SSR e recebe o contexto como props serializadas.
A suíte de paridade de plugins é o HITL Review mais um plugin de teste do próprio repositório que
exercita todos os tipos de extensão.
Consequences: o JS permanente fica restrito a `airflow-ui-plugins` e só carrega quando há plugin;
o resto da UI continua sem JS de framework; o plugin de teste passa a ser fixture versionada; CSP
e origem das actions seguem as regras do host.

## ADR-111: Rust puro; interop JS só temporário; widgets pesados em Rust

Status: accepted (2026-12-04)
Context: a UI React carrega Monaco (101,7 MB descompactado), Mermaid (5,5 MB), elkjs (1,6 MB),
React Flow, Chart.js, KaTeX, parser SQL em WASM e `html-to-image`; o Graph é o único port grande,
os quatro gráficos são barras simples, o Code é somente leitura + diff e JSON é texto validado. O
`elk-layout` 0.12.4 é um port Rust compatível com o JSON do elkjs 0.12.1, sob EPL-2.0; `merman`
renderiza Mermaid para SVG; `syntect` + `similar` cobrem o viewer read-only
(`docs/research/ui-heavy-widgets.md`).
Decision: Rust puro sempre; interop JS apenas temporário se o caminho Rust ficar grande demais, e
removido logo depois. Concretamente: graph com `elk-layout` (EPL-2.0, a adicionar ao `NOTICE`),
layout calculado no servidor e cacheado por versão da DAG; code viewer Rust somente leitura (line
numbers, wrap, copiar, busca do browser; sem folding); edição de JSON em `textarea` + validação;
Mermaid via `merman` (mesmo tipo de diagrama, não pixel-idêntico); export do graph em SVG em vez de
PNG (sem `html-to-image`). Zero JS fora da ilha de plugin do ADR-110.
Consequences: o `NOTICE` precisa ser atualizado quando `elk-layout` entrar — ainda não entrou, então
o arquivo não muda agora; layout no servidor custa CPU e exige cache por versão da DAG; o viewer de
código perde folding e o find widget do Monaco; Mermaid tem gate visual por tipo de diagrama; o
download de PNG deixa de existir (SVG no lugar), uma diferença deliberada do upstream.

## ADR-112: i18n com os 21 locales do upstream, resolver i18next e ICU4X

Status: accepted (2026-12-04)
Context: a UI tem 21 locales × 10 namespaces (210 arquivos JSON, ~1,7 MB) com categorias de plural
`_zero/_one/_two/_few/_many/_other`, referências `$t(namespace:key)`, `{{count, number}}`, RTL e
namespaces `dag`/`tasks` carregados sob demanda. Converter para Fluent/ICU mudaria as strings; o
runtime precisa aceitar os arquivos como estão (`docs/research/ui-dioxus-fullstack.md` §7,
`docs/research/ui-heavy-widgets.md` §5.7).
Decision: ler os arquivos i18next JSON do upstream com um resolvedor pequeno compatível com
i18next (chaves aninhadas, `$t`, sufixos de plural, interpolação) e usar ICU4X para plural e
formatação de número. Os 21 locales são suportados.
Consequences: os JSON do upstream entram sem conversão e a atribuição Apache-2.0 acompanha; o
resolvedor tem teste contra os arquivos reais; o locale do SSR vem de cookie + `Accept-Language`
(ADR-119); RTL entra junto com o CSS lógico.

## ADR-113: Comportamento congelado no 3.4.1, upgrade vira checklist

Status: accepted (2026-12-04)
Context: o comportamento alvo é o do Airflow 3.4.1 (commit
`d598b0dce41b5718769a4162c76da183246ab84b`), e o upstream continua mudando a UI. Sem uma regra, a
UI Rust persegue três versões ao mesmo tempo e o gate visual perde a baseline.
Decision: o comportamento é pinado no 3.4.1. Cada upgrade do Airflow transforma o diff da UI do
upstream (rotas, strings, tokens, chamadas de API, testes) num checklist de atualização da UI Rust,
executado como um pacote de PR próprio.
Consequences: o upgrade é um diff revisável, não uma reinterpretação; a baseline visual acompanha
a versão pinada; nenhuma mudança de comportamento do upstream entra por acidente.

Upgrade note (2026-12-18): the pinned target moved from 3.4.0 (`619a787ac81e8b7c8a9102fc78e3f0b00625d04e`) to 3.4.1 (`d598b0dce41b5718769a4162c76da183246ab84b`); the checklist applies to each Airflow tag move.

## ADR-114: Sem checkpoints por fase; paralelismo máximo; um PR por pacote de rota

Status: accepted (2026-12-04)
Context: o inventário fecha 20 units de fundação e 34 de rota, com lanes que só se sustentam se
`routes.rs`, o manifesto de ownership, os arquivos compartilhados e o CSS global ficarem
congelados no início. As units de rota têm dependências declaradas no `MAP.md`.
Decision: não há checkpoints de aprovação por fase. O trabalho roda com até 6 frentes paralelas,
um PR por pacote de rota com os testes de paridade do pacote, squash-merge quando verde.
Consequences: o contrato (rotas, URL, tokens, API) é congelado antes das lanes; PR de rota que
precisa de primitive nova abre PR pequeno no dono do kit em vez de forkar; verde é o critério de
merge, sem gate humano por fase; o `MAP.md` é o estado.

## ADR-115: Escolha da UI no setup por `[rust_ui] mode`

Status: accepted (2026-12-04; updated 2026-12-18: default `rust`)
Context: as duas UIs precisam conviver na mesma imagem durante a migração, e o deploy escolhe no
setup. A seção precisa ser inerte para o Python do upstream, que tolera seções e chaves
desconhecidas via `conf.get` (`docs/research/ui-plugins-and-ui-switch.md` §4).
Decision: a escolha é em runtime, pela env `AIRFLOW__RUST_UI__MODE=react|rust` (seção `[rust_ui]`),
com as duas UIs na mesma imagem. O default é `react` até a UI Rust cobrir todas as rotas; depois
vira `rust`.
Consequences: não há build-time choice nem imagem separada; `react` fica como escape hatch mesmo
depois do flip; a config não colide com o inventário do upstream.
Update (2026-12-18): o default virou `rust`; apenas `react` faz opt-out (`AIRFLOW__RUST_UI__MODE=react`
ou `[rust_ui] mode = react`). Valor vazio ou desconhecido usa `rust`, e um valor inválido emite um
único aviso no startup com o valor recebido e os valores válidos. Todas as 82 rotas do router 3.4.1
estão em `airflow-ui::route_ownership`; continuam no fallback Python o login/iframe FAB `/auth/*`,
`/pluginsv2`, `/static/i18n/*`, os children de metadata/extra-links e `core.multi_team`. `react`
continua como escape hatch sem rebuild nem migração de dados.

## ADR-116: Mesmas URLs na raiz, assets em `/static/rust-ui/`, server functions em `/ui/api/`

Status: accepted (2026-12-04)
Context: a UI React do 3.4.0 roteia na raiz do deployment, derivada do `<base href>`; `/ui` é a
entrada do shell e o namespace do BFF, não o basename do router. Um app Dioxus com
`base_path = "ui"` serviria `/ui/dags/...`, sem paridade. O Dioxus 0.7.10 tem panic de server
function com `base_path` e base path fixo em compile-time no release. `/assets` já é a página de
Assets do Airflow e `/static` é dos assets do upstream; `/ui/api` não colide com rota nenhuma do
upstream
(`docs/research/ui-dioxus-fullstack.md` §0, traps T1/T4/T5;
`docs/research/ui-plugins-and-ui-switch.md` §4.5).
Decision: a UI Rust fica na raiz do deployment com as mesmas URLs da UI React; preserva as 129
chaves de query e as 22 chaves de localStorage. Os assets do Dioxus ficam em `/static/rust-ui/`
(não em `/assets`, que é a página de Assets) e as server functions em `/ui/api/`. O app não usa
`base_path`; o front door despacha para o Dioxus ou para o React.
Consequences: deep links e bookmarks continuam válidos; deploy com `[api] base_url` não-root cai no
React (ADR-117); o modelo de query precisa aceitar chave repetida (`tags`, `teams`, `owners`,
`advanced_search`); o harness que compara os bytes de `/ui` continua válido até uma decisão sobre
redirect.

## ADR-117: Fallback de capacidade para o React

Status: accepted (2026-12-04)
Context: a filtragem por grants por DAG (`require_all_dags`) é parte dos dados e não existe nos
services nativos; `[api] base_url` com path quebra o base path compile-time do Dioxus 0.7; e o
`core.multi_team` ainda não é nativo. Até esses recursos existirem na UI Rust, servir essas
configurações nela vazaria DAGs ou quebraria links
(`docs/research/ui-dioxus-fullstack.md` traps T6/T19,
`docs/research/ui-plugins-and-ui-switch.md` §4.5).
Decision: o dispatcher cai no React para: usuários com grants por DAG, `[api] base_url` não-root e
`core.multi_team`, até cada um ser suportado nativamente. O fallback é por capability, não por
rota.
Consequences: o dispatcher avalia a capability por request (ou cacheia por sessão); esses casos
entram na taxa de fallback; cada suporte nativo remove uma linha do fallback e ganha teste próprio.
Update (2026-12-17, `core.multi_team`): o fallback vale para o front door inteiro, não só para as
páginas. Com `multi_team` ligado, toda rota de dados nativa (`/api/v2/*`, `/ui/auth/*`, `/auth/token`)
vai ao Python, as server functions (`/ui/api/*`) respondem 404 no modo `rust`, e só o shell React e
os arquivos estáticos continuam nativos. A regra é negar por padrão (`units::app`): rota nativa nova
já nasce coberta. O valor é lido como o `conf.getboolean` (`t`/`true`/`1`); um valor que a
referência rejeita conta como ligado. O suporte nativo depende de um auth manager com times: a
autorização Rust é a do FAB, que na 3.4.0 não implementa `_get_teams`, e o api-server Python com
FAB e `multi_team` falha na inicialização com `NotImplementedError`. Os compatíveis são o
SimpleAuthManager (só desenvolvimento) e o Keycloak (`core-concepts/multi-team.rst`).
Update (2026-12-17, `[api] base_url` com path): a UI Rust atende sob o path e esse caso sai do
fallback. O base path é lido em runtime, não o compile-time do Dioxus: o front door tira o prefixo
antes de rotear, reescreve os URLs `/static/rust-ui/` do `<head>` e dos `.js`, e informa o path ao
cliente em `<meta name="airflow-base-path">`. No app, `airflow-ui::base_path` envolve o history e o
document, as server functions usam o path no URL do servidor e os links crus passam por `with_base`.
Com `base_url` na raiz nada disso é instalado e a resposta não muda. Isso também vale para o
"cai no React" da ADR-116. Continuam no fallback os grants por DAG e o `core.multi_team`.
Update (2026-12-17, grants por DAG): o usuário com grants por DAG fica na UI Rust. Cada server
function confere o grant do DAG e da sub-entidade como a 3.4.0 (403 antes de ler o banco) e filtra
as linhas e os totais pelos DAGs legíveis (`harness/ui-parity/tests/access`). As rotas REST que
ainda não filtram continuam indo ao Python. Fica no fallback só o `core.multi_team`. Onde a 3.4.0
mostra um DAG que o usuário não lê, a UI nativa diverge de propósito (regra: nenhuma resposta nativa
cita um DAG ilegível):
- `admin/jobs`: pede só `Jobs`, como a 3.4.0, mas um usuário sem leitura de DAG vê apenas os jobs
  sem DAG.
- Lista de jobs: linhas e total omitem os jobs de DAGs ilegíveis; a 3.4.0 lista todos com o
  `dag_id`.
- State store de asset: a entrada fica, mas `last_updated_by` sai vazio quando o DAG que escreveu é
  ilegível; a 3.4.0 o cita.
- Materializar um asset por um DAG ilegível: 403 com texto genérico; o da 3.4.0 cita o DAG.
- Filtro `dag_ids=` da lista de assets: um DAG ilegível conta como inexistente (0 linhas); na 3.4.0
  o filtro confirma que o DAG existe.

## ADR-118: Cada PR de página porta os endpoints `/ui/*` que usa para `airflow-api-core`

Status: accepted (2026-12-04)
Context: a UI React não é só cliente de `/api/v2`: existem 34 padrões `/ui/*` no proxy do
api-server, 32 deles endpoints de dados ainda servidos pelo Python. `/ui/dags` devolve linhas
enriquecidas com latest runs e contadores que `/api/v2/dags` não tem; trocar um pelo outro recria
o N+1 que o endpoint evita. Server function que chama o fallback Python não é Rust puro
(`docs/research/ui-route-inventory.md` §1.7, traps 20/21;
`docs/research/ui-dioxus-fullstack.md` §3).
Decision: cada PR de página também porta para o crate compartilhado `airflow-api-core` os endpoints
`/ui/*` que a página usa. Server functions nunca chamam o fallback Python.
Consequences: a página só entra verde com o BFF nativo e teste de contrato do endpoint; o
`airflow-api-core` é a camada de aplicação compartilhada, com dono único; o fallback Python fica
restrito a rotas ainda não portadas.

## ADR-119: SSR do shell e da primeira página; cookies; middleware de refresh JWT

Status: accepted (2026-12-04)
Context: o SSR do Dioxus cria um `VirtualDom` por request, com pool inicial de 4 renderers, e não
enxerga localStorage; locale, timezone, tema e landing page vivem lá, então o HTML do servidor
divergiria do cliente e quebraria a hydration. Grid, graph e logs são pesados e não ganham nada no
HTML inicial. O refresh de JWT é middleware Python
(`docs/research/ui-dioxus-fullstack.md` §1.4, traps T12/T13/T14/T25;
`docs/research/ui-visual-parity.md` §4.8).
Decision: SSR do shell e da primeira página das listas; grid, graph e logs carregam depois da
hydration. Idioma, timezone e tema são espelhados em cookies (as mesmas chaves de localStorage são
mantidas). O middleware de refresh de JWT é portado para o Rust.
Consequences: sem flash de locale/timezone/tema e sem mismatch de hydration nesses valores; as
superfícies pesadas ficam client-only; a sessão da UI Rust tem a mesma janela de refresh da React;
cookies novos entram no contrato de auth e no harness.

## ADR-120: Cores de estado iguais ao upstream; `theme.tokens`/`theme.globalCss` confiáveis

Status: accepted (2026-12-04)
Context: o tema do 3.4.0 define 16 tokens semânticos de estado (mais `brand`, `danger`, `info`,
`warning`, `error`) em oklch; os badges `solid` 600 sobre branco falham WCAG AA, uma questão
conhecida do upstream. O deploy pode passar um `Theme` com `tokens` e `globalCss` pelo config
(`docs/research/ui-visual-parity.md` §1, §2.3, §5.7 e §8).
Decision: copiar as cores de estado do upstream exatamente, inclusive onde falham WCAG AA (a
questão é do upstream). Honrar `theme.tokens` e `theme.globalCss` como input confiável de admin.
Consequences: o gate visual compara contra as cores originais; corrigir contraste é decisão
separada que muda a baseline; `globalCss` é executado como o admin escreveu, sem sanitização — o
limite de confiança é o admin do deployment.

## ADR-121: CSS puro com variáveis dos tokens; `dioxus-primitives`; `chrono`; build pinado

Status: accepted (2026-12-04)
Context: o tema Chakra 3.37.0 + `theme.ts` do 3.4.0 emite 557 variáveis base e 303 semânticas por
modo; as recipes não são os defaults do Chakra (Button/IconButton `sm` 36 px, Table `sm`, Dialog
`xl`). `dioxus-primitives` cobre comportamento acessível (dialog, menu, popover, tooltip, select,
checkbox, switch, tabs, toast, calendar) sem estilo. O `dx` baixa wasm-bindgen/wasm-opt em build
time, o que não é hermético. O workspace já tem `chrono`/`chrono-tz`
(`docs/research/ui-visual-parity.md` §1.1, §3.5, §4.2-4.4; `docs/research/ui-heavy-widgets.md` §5.4,
trap T11 de `ui-dioxus-fullstack.md`).
Decision: CSS puro com variáveis geradas a partir dos tokens do Chakra (sem Tailwind, sem Node no
build do app); `dioxus-primitives` para foco/teclado/ARIA; `chrono` para datas; `dx`,
wasm-bindgen e wasm-opt pinados, com build reproduzível.
Consequences: `tokens.css` é gerado uma vez e versionado (o gerador não entra no build); as recipes
são CSS, não um motor de props do Chakra; ícones viram sprite SVG versionado, não crate genérico;
o Docker fixa as versões das ferramentas e não baixa nada em tempo de build.

## ADR-122: Gate de aceitação por rota com fixture mode e diff visual

Status: accepted (2026-12-04)
Context: tempo relativo, duração, ordenação, auto-refresh e dados de gráfico se movem, então uma
screenshot contra um Airflow vivo não é comparável. O upstream tem 26 specs Playwright e 185
`data-testid`; a pesquisa recomenda fixture API, relógio congelado, ≤0,1% de pixels e diff de
estilo computado (`docs/research/ui-visual-parity.md` §5;
`docs/research/ui-dioxus-fullstack.md` §6; `docs/research/ui-route-inventory.md` trap 23).
Decision: cada rota tem gate de aceitação sobre dados fixos servidos pelo modo `--ui-fixtures` do
api-server: a suíte Playwright adaptada do upstream verde no deployment misto, ≤0,1% de diferença de
pixels e checagem de estilos computados.
Consequences: o `--ui-fixtures` é um modo suportado do api-server e uma fixture versionada; as duas
UIs são fotografadas contra o mesmo dataset e o mesmo relógio; acima do limite exige revisão
manual registrada no PR; a suíte original é o contrato de test IDs.

## ADR-123: Primeira página Pools; ondas de migração

Status: accepted (2026-12-04)
Context: Pools usa endpoints `/api/v2` já nativos, é uma página pequena (626 LOC) e exercita SSR,
hydration, auth, CSRF, build, Docker e Playwright sem depender do BFF `/ui/*` nem do Grid. O
`DetailsLayout` é o gate de ~10 units de detalhe
(`docs/research/ui-route-inventory.md` §5.2, §7.3, §12;
`docs/research/ui-dioxus-fullstack.md` §9.6).
Decision: a primeira página ponta a ponta é Pools. Depois, a Wave 1 (listas e admin) roda em
paralelo com o shell de detalhe + Grid + Graph; a Wave 2 (famílias de detalhe) vem depois. As
ondas e lanes estão no `MAP.md`.
Consequences: Pools fecha o caminho de ponta a ponta antes do volume; a Wave 1 entrega uso diário
sem tocar no Grid; a Wave 2 só começa com FND-09/10/11 verdes; a ordem é estado do `MAP.md`, não
checkpoint.

## ADR-124: Triggerer compartilha um runner asyncio de vida longa

Status: accepted (2026-12-22)
Context: o ADR-063 deixou um interpretador Python por trigger, encerrado no primeiro evento. Isso
não escala (centenas de triggers deferidas = centenas de processos), perde eventos de triggers
multi-evento e nunca roda `on_kill()`/`cleanup()`/`timeout_after`. A referência 3.4.1 usa um único
subprocesso runner com um loop asyncio e um protocolo de mensagens com o supervisor.
Decision: `scripts/triggerer_runner.py` vira um processo de vida longa por triggerer, com um loop
asyncio hospedando todas as triggers atribuídas, cache de classes por classpath e protocolo JSON
por linha no stdin/stdout: comandos `start`/`create`/`cancel` (motivo `user`, `release`, `timeout`,
`shutdown`)/`shutdown`, registros `heartbeat`/`event`/`callback`/`failed`/`finished`. O pai Rust
continua dono de atribuição, prazos de `trigger_timeout` (cancelamento proativo), escrita de
estado e protocolo; o runner executa só código de usuário/provider mais o glue de ciclo de vida.
`on_kill()` roda apenas em cancelamento por ação do usuário, limitado por
`[triggerer] on_kill_timeout`; `cleanup()` roda em toda saída; timeout não chama `on_kill()`. O
runner sai no EOF do stdin (SIGKILL do pai), é morto quando o loop fica mudo além de
`[triggerer] runner_health_check_threshold` (as triggers do job são liberadas para reatribuição) e
é reciclado após `RUST_TRIGGERER_RUNNER_MAX_TRIGGERS` ciclos ocioso. `RUST_TRIGGERER_REFERENCE` e
os scripts `triggerer_child.py`/`triggerer_reference_child.py` são removidos.
Consequences: um trigger bloqueante ainda atrasa os demais do mesmo runner até o health check
matá-lo e reatribuí-los (mesmo modelo de um runner da referência); o custo de memória por trigger
cai para o de um único interpretador compartilhado; `harness/triggerer/run.sh` continua provando o
canário e `semantics.sh` prova multi-evento, timeout, cancelamento por usuário e SIGTERM contra o
triggerer de referência. Ficam abertos: asset watchers, shared streams, filas/times, logs e
métricas (linhas TR do `docs/FUNCTIONAL_GAPS.md`).

## ADR-125: Expansão literal de tasks mapped na criação do run

Status: accepted (2026-12-23)
Context: na 3.4.1 a criação do run (`DagRun.verify_integrity` → `TaskInstance` init) já materializa a
primeira expansão de cada task mapped: uma `dynamic_region` de topo por task mapped (inclusive cada
membro de um mapped task group), e então `range(mapped_length)` de TIs literais ou um placeholder
`-1` quando o comprimento depende de XCom/upstream; um comprimento literal zero no root nasce
`skipped`. A `slot_key` da região é determinística (SHA-256 de dag/run/node com tamanho prefixado,
16 bytes zero e o parent index `-1` em big-endian). `verify_integrity` roda
`DagRun.reconcile_legacy_expansions` antes de criar rows, e o restart de um attempt superseded
arquiva a linha e reconcilia as expansões.
Decision: `crates/airflow-dags/src/dags_write.rs` porta isso: `task_settings::DagTasks` calcula o
`MappedContext` (grupos mapeados do mais interno ao mais externo, `in_loop`), `expand_input`,
`is_mapped_task`, `needs_expansion` e o comprimento literal (produto checked do count da task por
cada grupo mapeado ancestral; `None` quando qualquer entrada é xcomref ou mapped argument);
`ensure_original_regions` insere todas as regiões de topo faltantes num único statement com
`on conflict (slot_key) do nothing`, relê os ids e `insert_task_instances` grava placeholders ou
índices literais num único `unnest($1::text[], $2::int[])`. `clear_api::reconcile_legacy_expansions`
passa a ser `pub` e `supersede_restarting_attempt` (reexportado) arquiva o attempt como
`superseded` e reconcilia; o 501 do EX-26 virou essa chamada no `airflow-execution`.
Tasks dentro de loop mantêm o placeholder de hoje (nenhuma região), e um comprimento vazio vira
`skipped` só quando não há upstream, `depends_on_past` nem `wait_for_downstream`. Supersede o
ADR-031 na parte que deixava as tasks mapeadas sem expansão na criação.
Consequences: `harness/api/mapped-creation.sh` compara, via API e backfill, as rows de
`dynamic_region`/`task_instance` de todos os formatos de expansão (literal, produto, zero no root e
abaixo de upstream, XCom, `expand_kwargs`, mapped group aninhado, segunda ordem, consumidor) contra a
3.4.1: 125 linhas idênticas. A expansão posterior à criação (scheduler) é a metade seguinte desta
mesma linha.

## ADR-126: Um Dag que não grava vira import error do arquivo, e erros de banco são retentados

Status: accepted (2026-12-23)
Context: na 3.4.1, `update_dag_parsing_results_in_db` (`dag_processing/collection.py:601-717`)
grava primeiro o bulk (`SerializedDAG.bulk_write_to_db`: linhas de `dag`, tags, assets) e depois
cada Dag em `_serialize_dag_capturing_errors` (`:256-310`): um erro que não seja
`OperationalError` vira `import_error` do arquivo do Dag, com o traceback cortado em
`[core] dagbag_import_error_traceback_depth`, e os outros Dags do arquivo continuam. A escrita
inteira é repetida em `run_with_db_retries` (`utils/retries.py:38-53`): `[database]
max_db_retries` (3 tentativas), espera exponencial aleatória (`multiplier=0.5`, teto 5 s), e erro
de tentativa anterior não é registrado. `_update_import_errors` e `_update_dag_warnings` vêm
depois, cada um com o seu `try/except`: os Dags ficam quando só eles falham. No port nativo,
`airflow-dagproc/src/port.rs::persist` gravava o arquivo inteiro numa transação: um erro de um Dag
derrubava todos, com uma linha de log e nada na UI.
Decision: `persist` faz uma primeira passada com exatamente os statements de hoje (sem
savepoint). Um erro retentável (`retryable_sqlx`: SQLSTATE 08xxx, 40001, 40P01, 55P03, 53300,
57P01/57P02/57P03, 57014 só de timeout, ou perda de conexão/pool) não dorme no writer: o arquivo
volta para a fila com `WriteRetries` (espera exponencial aleatória `0,5 s × 2^(n-1)`, teto 5 s, até
`max_db_retries` tentativas) e a descoberta não o reparseia antes da hora; depois da última
tentativa a espera cresce até `min_file_process_interval`, sem `import_error`. Um erro não retentável repete
o arquivo uma vez com um savepoint por Dag: o Dag que falha volta ao savepoint e vira
`import_error` do seu arquivo (Dag id + motivo, cortado em `dagbag_import_error_traceback_depth`,
sem senha nem DSN), os outros são gravados; `import_error` e `dag_warning` têm savepoint próprio.
Um erro de bulk não retentável (tags, assets, referências) não é
retentado: a transação volta, as últimas versões boas ficam, e um `import_error` do arquivo é
escrito em transação própria. Quando esse import error foi escrito, o arquivo conta como parseado
(com o snapshot), então uma falha permanente não é reparseada a cada volta nem impede o parse
periódico dos outros arquivos; se nem o import error pôde ser escrito, vale o backoff.
Consequences: `harness/dagproc/write-errors.sh` compara, contra o dag-processor de referência, o
arquivo com um Dag bom e um Dag não serializável (`dag`, `serialized_dag`, `import_error` com o
motivo final): 1 Dag bom gravado e 1 import error dos dois lados. Diferenças conhecidas,
documentadas no harness: um valor jsonb com NUL - se o Dag ruim vem primeiro (a ordem é a de um `set`), a 3.4.1 aborta a
transação do arquivo e nenhuma linha de `dag`/`serialized_dag` aparece (se o bom vem primeiro, o sync
de permissões do FAB já fez commit das duas linhas de `dag` e do `serialized_dag` bom); numa tentativa seguinte ela pode gravar um `import_error`
enganoso (`ForeignKeyViolation` da sessão abortada, verificado na imagem 3.4.1), enquanto o nativo
desfaz só o Dag ruim, mantém o bom e grava o import error real. `has_import_errors`/`is_stale`: a 3.4.1
marca `true`/stale na linha do Dag que falhou (o bulk já a tinha gravado); no nativo o savepoint
desfaz a linha do Dag que falhou, então ela só é marcada se já existia - um Dag novo que falha não
aparece, mas o import error do arquivo aparece. Um arquivo saudável não ganha nenhum statement
(savepoint = 0, uma escrita por Dag, provado em teste com `ScratchDatabase`).

## ADR-127: Expansão em tempo de execução das tasks mapped no scheduler

Status: accepted (2026-12-23)
Context: a 3.4.1 expande o placeholder `-1` em `_get_ready_tis` (`dagrun.py:1767-1830`) depois que as
dependências passam: `TI.expand_mapped_task` (`taskinstance.py:3245-3446`) resolve o
`get_mapped_ti_count`, marca o placeholder `skipped` num comprimento zero, `upstream_failed` quando
não resolve, promove a índice 0 (ou apaga o placeholder quando o índice 0 já existe), cria só os
índices acima do máximo atual e marca `removed` os além do comprimento.
Decision: `crates/airflow-scheduler/src/mapped.rs` porta isso. O comprimento de um XCom vem de
`xcom_v2.mapped_length` (`xcom_arg.py:150-260`), nunca de `len(value)`: um produtor mapeado contribui
com a contagem das suas rows de XCom (`map_index >= 0`), map/zip/concat combinam os argumentos, e só
os produtores referenciados são lidos, numa query por passe e run. Comprimento desconhecido marca o
placeholder `upstream_failed` com uma linha de log; um produtor mapeado que compartilha um mapped
task group não é resolvido (visível: `upstream_failed` + log, porque as coordenadas por índice ainda
não são portadas). Todas as escritas ficam na região do placeholder, com `updated_at`; a promoção e
os novos índices seguem `get_last_try_numbers`, `max_tries` e um `context_carrier` novo; attempts
arquivados do placeholder são apagados quando `try_number > 0`; um placeholder na região sentinela
muda para a região da task (`ensure_original_region`, o get-or-create do #266). Índices criados
numa expansão são agendados no passe seguinte, não no mesmo como na referência.
Faltam: `_revise_map_indexes_if_mapped` (efeito visível: depois de um clear ou de uma mudança de
comprimento de upstream, a região não é reexpandida nem reduzida até o próximo placeholder) e as
dependências por índice dentro de um mapped task group (efeito visível: `b[1]` depende de todo `a`,
então um `a[0]` falho falha todos os `b`).
Consequences: `harness/scheduler/mapped.sh` A/B com quatro probes (sucesso literal com downstream,
uma instância que falha, comprimento zero no meio da Dag, e expansões em tempo de execução: XCom
lista, produto de dois XComs, `expand_kwargs` sobre XCom, produtor mapeado e mapped group sobre
XCom).

## ADR-128: Listeners de plugin das escritas da API num filho Python chamado depois do commit

Contexto: a referência chama `on_task_instance_*`, `on_dag_run_success/failed`, `on_asset_changed` e
`on_asset_event_emitted` depois do flush e antes do commit do pedido; o código é do usuário.
Decisão: o api-server Rust mantém um filho (`RUST_API_LISTENER_CHILD`), ligado só quando o snapshot
de metadados mostra um listener, e o chama depois do commit e antes de montar a resposta. O filho
carrega os objetos ORM numa sessão própria, chama os hooks e faz commit do que o listener mudou
neles. Alternativa rejeitada: chamar antes do commit, de outro processo: o listener não vê a
transação aberta, as mudanças no objeto se perdem ou esperam os locks do pedido. Consequências: as
diferenças estão em `PYTHON_FALLBACKS.md`; `harness/api/listeners.sh` compara.

## ADR-129: Timetable de plugin no scheduler num filho Python de vida longa

Contexto: a referência chama `next_run_info_from_dag_model`, `generate_run_id`,
`run_info_from_dag_run` e `next_dagrun_info_v2` da timetable a cada run agendado; o código é do
usuário. Um processo por chamada importaria o Airflow de novo, segurando as linhas de `dag`.
Decisão: o scheduler usa `backfill_timetable_child.py --serve` (`RUST_API_BACKFILL_CHILD`), um
processo iniciado no primeiro run de uma timetable de plugin, que responde o run e o slot seguinte
numa só ida e volta. Sem timetable de plugin nada é iniciado. Diferenças: o filho não vê a
transação do scheduler; uma chamada é abandonada depois de 120 s (o filho é morto e o Dag é tentado
de novo depois de 60 s); o código do plugin fica em cache até o filho reiniciar, como no processo do
scheduler da referência.

## ADR-130: Listeners de Dag run do scheduler no mesmo filho da API, depois do commit

Contexto: a referência chama `on_dag_run_running/success/failed` (`notify_dagrun_state_changed`)
dentro do loop do scheduler, antes do commit. O código é do usuário.
Decisão: o scheduler usa `listener_child.py` (`RUST_API_LISTENER_CHILD`) como o api-server
(ADR-128). No primeiro run iniciado ou finalizado, um filho que sai em seguida responde se algum
plugin implementa um hook de Dag run; se não, nada mais é iniciado. A chamada vem depois do commit
e o scheduler espera a resposta, como a referência espera o listener. Alternativa rejeitada:
detectar no Rust: plugins podem vir de entry points e de providers, que só o Python enumera.
Consequências: as diferenças da ADR-128; um filho que morre é registrado em log e o hook se perde;
`harness/scheduler/run-listeners.sh` compara.

## ADR-131: O worker tira a mensagem da fila e a registra em `unacked` num passo atômico

Status: accepted (2026-12-29)
Context: o kombu (e o worker até aqui) faz `BRPOP` e só depois grava a mensagem em `unacked`. Se a
resposta se perde entre os dois passos (conexão derrubada ou timeout de socket), a mensagem não está
na fila nem em `unacked`: a task se perde.
Decision: um script Lua move a mensagem para `unacked`/`unacked_index`, no formato do kombu, e só
então a remove da lista. Com as filas vazias, o slot espera até 1 s com
`BRPOPLPUSH fila "fila\x06\x16rust-hold"`: a espera retira a mensagem, por isso divide o consumo com
o `BRPOP` de workers Python na mesma fila, e o script lê as listas `rust-hold` antes das filas. Ao
parar, o worker devolve às filas o que restar nelas. As conexões do broker passam a ter timeout de
socket (30 s). Substitui o `BRPOP` citado no ADR-046; o resto do ADR-046 vale.
Consequences: uma resposta perdida no script atrasa a mensagem até o `visibility_timeout` (24 h por
padrão), e na espera ela fica em `rust-hold` até o próximo slot Rust (até 1 s); em nenhum caso se
perde. Limite: workers Python não leem `rust-hold`, então uma mensagem deixada ali por um worker
morto à força espera algum worker Rust daquela fila. Antes de tirar o último worker Rust de uma
fila (rollback para workers Python), confira `LLEN` e devolva o que restar, até a resposta vir vazia
(com `global_keyprefix`, as duas chaves levam o prefixo):
`redis-cli -n <db> RPOPLPUSH $'<fila>\x06\x16rust-hold' <fila>`. A espera acorda para uma fila, só na prioridade
0, e passa à fila seguinte quando expira; o resto é visto em até 1 s. O Redis precisa permitir `EVAL` e `BRPOPLPUSH`; em `maxmemory` com
`noeviction`, a mensagem continua na fila e o slot registra o erro até haver memória.

## ADR-132: Unported clear and state patch requests go to the reference

Context: ADR-032 answers 501 for mapped, loop, `task_instance_ids`, `task_group_id` and
`run_on_latest_version` clears, and the state patch did the same for `include_future`/`include_past`
and loops, although the Python api-server is running behind the front door.
Decision: the api-server checks, before any write, whether the native code would refuse the request
and sends it to the reference. This covers `clearTaskInstances`, the task instance and task group
PATCH routes, the bulk task instance PATCH (run ranges) and, from the Rust UI, the clears and the
single patch through their REST routes. The native functions keep the 501 for callers with no
reference. Replaces the 501 part of ADR-032 for these routes. No native port.

## ADR-133: Releases are cut from a release/X.Y.x branch, and the soak runs in CI

Context: the released tree must be the tested tree (`tree(vX.Y.Z) == tree(rc)`), so `main` was
frozen from the release candidate until the promotion, including a soak of hours on a maintainer's
machine.
Decision: at the freeze a `release/X.Y.x` branch is cut from `main`; release-please keeps a release
PR on it, and the RC, parity run and merge happen there. A fix lands on `main` first and is
cherry-picked. The RC workflow is still dispatched from `main` (input `branch`), so the signing
identity that the promotion accepts does not change. After the promotion the release commit is
ported to `main` with `last-release-sha` in the release-please config. The soak is a workflow
(`soak.yml`) with the criteria in `RELEASING.md`.
Alternatives rejected: merging the release branch back with a merge commit (the repository squashes);
dispatching the RC from the release branch (widens the accepted signing identity).
Consequences: the port to `main` is a manual PR after each release. The RC builds the branch with
the workflow definitions of `main`, so a workflow change on `main` must keep working on an open
release branch. Upgrade and rollback stay manual.

## ADR-134: Um só pai Python quente para todo o parse

Context: o ADR-036 tinha um pooler por slot. Com o pré-import dos módulos `airflow.*` que o arquivo
importa (`parsing_pre_import_modules`), cada pooler guardava a própria cópia dos providers, e a
memória crescia com `parsing_processes`. O 3.4.1 tem um só manager, que faz `fork()` de todos.
Decision: um único `dagproc_child.py --pool` importa o Airflow uma vez. Cada pedido é um `fork()`
dele; o manager mantém até `parsing_processes` pedidos em voo e casa as respostas pelo `id`. O
timeout por arquivo continua no pai Python. Se o pai morre, os arquivos em voo são refeitos um de
cada vez num pai novo, para que só o culpado receba o erro. Substitui o "pooler por slot" do ADR-036.
Consequences: uma cópia dos módulos, compartilhada por copy-on-write. A reciclagem
(`RUST_DAGPROC_POOL_RECYCLE`) vale por pedido em voo: o pai é trocado após o limite vezes
`parsing_processes`.

## ADR-135: No release PR on main

Context: release-please also kept a release PR on `main`. It was never merged (ADR-133) and read as
the pending release.
Decision: release-please runs only on `release/X.Y.x`. The maintainer picks the branch name of a
minor release from the commits since `last-release-sha` (command in `RELEASING.md`); release-please
on the branch computes the version itself. The port step and `last-release-sha` stay, because the
next release branch is cut from `main`.
Alternative rejected: keeping the PR and labelling it, which still leaves a mergeable PR open.
