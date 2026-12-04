# Research — tópicos de risco, atribuídos

Status 2026-11-19: `postgres-schema.md`, `api-v2-contract.md`, `execution-api.md`,
`config-precedence.md` **entregues**. Os demais seguem na fila, na ordem P1 → P3.

Regra: cada tópico vira `docs/research/<slug>.md`, escrito contra **fonte primária** (código e docs
da versão 3.4.0 em `reference/airflow`, docs.rs, repositório do crate, specs), citando arquivo:linha
ou URL. Nada de memória do Airflow 2.x. Um tópico só bloqueia as units que dependem dele.

Nada foi pesquisado ainda: o research começa depois da revisão de design, porque a escolha de
crates depende das respostas (ADR-015 é `proposed`).

## UI Dioxus — entregue 2026-12-04 (inglês)

Plano em `MAP.md` seção **UI Dioxus** e ADR-107…123.

| arquivo | pergunta |
|---|---|
| `ui-dioxus-fullstack.md` | como montar Dioxus 0.7 fullstack no front door axum, SSR/hydration, server functions, i18n e auth |
| `ui-heavy-widgets.md` | opções Rust puro para graph, charts, Monaco, Markdown/Mermaid, logs, datas e as libs pequenas |
| `ui-plugins-and-ui-switch.md` | contrato dos plugins React/FAB e o switch `[rust_ui] mode = react\|rust` |
| `ui-route-inventory.md` | as 67 entradas de rota, 129 query keys, 22 localStorage keys, as 20 units de fundação e 34 de rota |
| `ui-visual-parity.md` | tema Chakra 3.37.0, recipes, primitives, acessibilidade e o método de regressão visual |
| `ui-token-tables.md` | os valores dos tokens (cores, spacing, radii, tipografia, breakpoints) |

## P0 — bloqueiam a fase 3/4 (leitura e escrita)

| slug | pergunta | fonte primária a ler |
|---|---|---|
| `postgres-schema` | schema exato 3.4.0: 75 tabelas, tipos, índices, FKs, enums; por que 73 após `db migrate` isolado e 75 no stack; `alembic_version = b4f1a7d2c903` | `airflow-core/src/airflow/migrations/versions/*`, dump `--schema-only` da instância |
| `alembic-parity` | como reproduzir a cadeia sem Alembic; o que clientes leem de `alembic_version`; downgrade é contrato? | `airflow-core/src/airflow/migrations/`, `utils/db.py` |
| `config-precedence` | resolução de `airflow.cfg` + `AIRFLOW__*` + defaults; formato de `config list`; chaves sensíveis | `airflow-core/src/airflow/configuration.py`, `config_templates/config.yml` |
| `fernert` | Fernet do 3.4.0: versão do token, rotação, onde é aplicado (connection/variable), interop do `cryptography` | `airflow-core/src/airflow/utils/fernet.py` |
| `auth-fab` | login por sessão, JWT do API v2, roles/permissões, `ab_*`, `users create`; o que o cliente real usa | `providers/fab/auth_manager/`, `airflow-core/src/airflow/api_fastapi/auth/` |
| `api-v2-contract` | 134 operações: status, headers, forma de erro, paginação, ordem de chaves, `total_entries`, filtros | o OpenAPI gravado da instância 3.4.0, `core_api/routes/public/`, `common/parameters/` |
| `execution-api` | rotas reais de `/execution/` (não há OpenAPI exposto), JWT por TI, `ti:self`, scopes `execution`/`workload` | `execution_api/routes/*`, `task-sdk/src/airflow/sdk/api/client.py` |

## P1 — bloqueiam a fase 6/7 (scheduling e execução)

| slug | pergunta | fonte primária |
|---|---|---|
| `celery-protocol` | mensagem kombu sobre Redis: envelope, headers, `task_id`, `args`, `callbacks`, ack/retry, `inspect ping`; o que o worker Rust precisa emitir/consumir | `providers/celery/executors/`, fonte do kombu/celery |
| `scheduler-semantics` | ordem de avaliação, `catchup`, `max_active_runs`, `depends_on_past`, trigger rules, pools/queues, `next_dagrun` | `airflow-core/src/airflow/jobs/scheduler_job_runner.py`, `models/dag.py`, `timetables/` |
| `cron-timetable` | croniter × cron 5 campos + `@daily` etc; timezone/DST com pendulum | `timetables/`, `utils/dates.py` |
| `dag-serialization` | formato do `serialized_dag` v2 (`rtif_v1`/`rtif_v2`), o que o scheduler lê, como o dag-processor grava | `serialization/`, `models/serialized_dag.py` |
| `task-logs` | layout de arquivo (`{dag_id}/{task_id}/{run}/{try}.log`), formato de linha, `logs/{try_number}` na API | `utils/log/`, `api_fastapi/core_api/routes/public/log.py` |
| `triggerer` | triggers deferrable, tabela `trigger`, protocolo triggerer↔scheduler | `jobs/triggerer_job_runner.py`, `models/trigger.py` |

## P2 — formato e ruído (afetam a barra de equivalência)

| slug | pergunta | fonte primária |
|---|---|---|
| `json-shapes` | pydantic/msgspec: ordem de chaves, `datetime` com offset, `null` vs omissão, `Decimal`, enums | `core_api/datamodels/`, `common/parameters/` |
| `structlog-output` | formato das linhas de log (JSON? cores?), campos, `loc=`, timestamps | `airflow-core/src/airflow/logging_config.py` |
| `jwt-parity` | PyJWT + itsdangerous: claims, `aud`, `iss`, `exp`, algoritmo, segredo do compose | `api_fastapi/auth/tokens.py`, `security/` |
| `sqlalchemy-or-mapping` | o que o ORM faz que SQL explícito não faz (defaults Python, `onupdate`, JSON encoding, `UTCDateTime`) | `models/base.py`, `utils/sqlalchemy.py` |

## P3 — decisões de borda

| slug | pergunta |
|---|---|
| `ui-assets` | como os assets são servidos (`/ui`, fallback SPA), headers, cache; o que a UI chama |
| `example-dags-corpus` | quais dos 121 DAGs de exemplo são parseáveis sem providers fora do conjunto (import_errors esperados) |
| `compose-parity` | diferenças aceitáveis de healthcheck entre `compose.reference.yaml` e `docker-compose.yaml` |
