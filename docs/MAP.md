# MAP — plano e estado do port

Atualizado: 2026-11-26. Este arquivo é o plano e o estado do port; a prova medida é o replay e os
goldens do `harness/`. Não copie conteúdo de `DECISIONS.md` para cá.

## Objetivo

Substituto em Rust do stack do Apache Airflow 3.4.0 definido por `compose.reference.yaml`:
api-server (API v2 + UI), scheduler, dag-processor, worker Celery, triggerer, init; PostgreSQL 16
com o schema 3.4.0; Redis 7.2 como broker; CLI `airflow` com os comandos do compose; contrato
`airflow.sdk` para autores de DAG e `/execution/` entre worker e api-server.

Referência: `reference/airflow` @ `619a787ac81e8b7c8a9102fc78e3f0b00625d04e` (tag 3.4.0), somente leitura.
Barra: `app replay` 100% no original e depois no front door; `gate` verde por unit; dump normalizado
do PostgreSQL equivalente. Sem tolerância numérica. `app lift` só com fallback 0.

## ADRs

Índice em [`DECISIONS.md`](DECISIONS.md). `accepted` (2026-11-19): ADR-001…009, ADR-016, ADR-019.
`proposed`: ADR-010…015, ADR-017, ADR-018, ADR-033.

**Restrição imutável (ADR-019)**: DAGs e tasks do usuário continuam em Python, rodando em CPython
embutido no dag-processor e no worker. O port nunca troca o formato de autoria.

## Fases (proposta, não aprovada)

| fase | escopo | prova | estado |
|---|---|---|---|
| 0 | verdade montada: reference pinado, `.venv` 3.4.0, stack original saudável, análise e diagnóstico | comandos da Fase 0 | **done** (2026-11-19) |
| 1 | harness: corpus HTTP/CLI, `run-original-stack.sh`, reset por `seed_template`, `app record` + `replay` 100% no original | `app replay` | **done** |
| 1b | camada B: canário (Bash, XCom, retry, deferrable) com golden scriptado | `harness/canary/run.sh` | **done** |
| 2 | front door: `crates/airflow-api-server` (axum) + binário `airflow`; proxy/exec para o original | `app replay` HTTP e CLI | **done** (HTTP 327/327 fallback 99,1%; CLI 183/183 fallback 99,5%) |
| 3 | leitura: config, `db migrate`, famílias `dags` (+ writes de dag/run/TI/clear, `/dagSources`, tries, `/jobs`, `/eventLogs`, `/dagVersions`, `/assets` quando o crate fechar) | casos verdes | **done** (HTTP 387/387, fallback 57,4 %) |
| 4 | escrita: `users create`, connections/variables/pools writes | casos + dump | open (as escritas de dags estão na fase 3) |
| 5 | DAG: dag-processor (parse + serialized_dag + dag_bundle + dag_version), `dags list` | caso do canário | **U1–U5 done**; U6 parcial (import errors/warnings + priority parse + execução e criação de callbacks); deadline: rows/scheduler/triggerer executados; o executor usa um child do scheduler (ADR-099) |
| 6 | schedule: scheduler nativo (run manual → scheduled → queued → worker), depois runs agendados/pools/concorrência/retries | dump + canário | **U5/U6 done** (canário, run agendado, callbacks de DAG/task e backfills batem o golden com o scheduler Rust); U7–U9 abertos |
| 7 | execução: worker + fila + Execution API + XCom + logs de task + triggerer | canário ponta a ponta | **runtime todo nativo** (`harness/canary/all-native.sh`: scheduler + worker + Execution API + triggerer Rust batem o golden; ADR-063) |
| 7b | executor nativo: publica `execute_workload` no Redis (kombu/Celery) e lê `celery_taskmeta` | frame do Redis + worker real consome | **done** |
| 8 | UI assets e logs via API | casos HTTP | **done** (UI 3.4.0 servida pelo api-server Rust) |
| 8b | stack empacotado: imagem + `docker-compose.yaml` | `harness/stack/rust.sh` | **done** (7 healthchecks + canário success; init 100% Rust) |
| 9 | lift | fallback 0 | **done** (HTTP 387/387, fallback 0; `/plugins` e `/providers` nativos) |

Prioridade dentro da fase 3: `dags` concentra **68 das 134 operações** de `/api/v2` e é a família que
a UI mais chama (91 literais `/api/v2/...` distintos nos assets). Auth não é detalhe de fase: só
**3 das 134** operações são públicas — o corpus HTTP precisa de sessão/JWT desde o primeiro caso
(`docs/research/api-v2-contract.md`).

## Unidades e evidências

| unit | crate | estado | prova |
|---|---|---|---|
| version (`airflow version`, `GET /api/v2/version`, HEAD) | `crates/airflow-version` | **done** | replay HTTP 327/327 + CLI 183/183; testes da unit |
| db (`GET /api/v2/monitor/health`, DSN, pool) | `crates/airflow-db` | **done** (health) | replay HTTP 327/327; testes da unit |
| config (`config list`, `config get-value`, 403 de `/api/v2/config`) | `crates/airflow-config` | **done** | HTTP 327/327 fallback 89,3 %; CLI 172/172 fallback 73,8 % |
| migrate (`db migrate`, schema golden + stamp) | `crates/airflow-db` | **done** | `scripts/check-schema-parity.sh`: 75 tabelas, heads b4f1a7d2c903/02ca36b0235b |
| dags (`/dags`, `/dags/{id}`, `/details`, `/tasks`, `/dagVersions[+{n}]`, `/dagRuns`, `/taskInstances[+{task}]`, `hitlDetails[+tries]`, `state-store[+{key}] (task e asset)`, `logs/{try}` e `externalLogUrl/{try}`, `dependencies`, `xcomEntries`, `dagTags`, `dagBundles`, `dagStats`, `PATCH /dags/{id}`, `POST /dagRuns`, `PATCH /dagRuns/{run}`, `POST /dagRuns/{run}/clear`, `POST /clearDagRuns`, `POST /clearPartitions`, `GET /dagVersions/diff`, `GET /taskInstances/{task}/links`, `PATCH /taskInstances/{task}[+/dry_run]`, `GET /dagRuns/{run}/wait`, `PATCH /taskGroupInstances/{group}[+/dry_run]`, `POST /clearTaskInstances`, `/dagSources/{id}`, `/taskInstances/{task}/tries[+{n}]`, `PUT /parseDagFile/{token}`, `POST /assets/{id}/materialize`) | `crates/airflow-dags` | **done** | HTTP 387/387 fallback 0 %; canário dispara, espera, limpa, patcheia note/estado e lê o histórico de tries; `harness/api/hitl-details.sh` compara 34 leituras de HITL e `task-state-store.sh` 47 leituras/escritas do state store e `logs.sh` 20 leituras de log e `dependencies.sh` 13 leituras e `clear-run.sh` 7 chamadas + 4 dumps e `bulk-clear.sh` 9 chamadas + 5 dumps e `clear-partitions.sh` 15 chamadas + 2 dumps e `dag-version-diff.sh` 24 chamadas (inclui mapped) e `extra-links.sh` 10 chamadas e `asset-state-store.sh` 22 chamadas e `parse.sh` 5 chamadas + 4 dumps e `materialize.sh` 5 chamadas + 3 dumps e `list-mapped.sh` 11 chamadas e `task-instance-dry-run.sh` 14 blocos e `dag-run-wait.sh` 23 blocos e `task-group-patch.sh` 19 blocos |
| cli_dags (`airflow dags list`, o renderer `SimpleTable` e `pools|connections|variables list`) | `crates/airflow-cli-dags` | **done** | tabela byte-idêntica (rich `SimpleTable`); CLI 183/183 fallback 72,7 % |
| bundle (`dag_bundle` sync/desativação, walk com sufixo/`__pycache__`/sniff) | `crates/airflow-bundle` | **done (U3 parcial)** | `harness/dagproc/bundles.sh`: 4 bundles ativos iguais ao seed + sync num DB migrado; testes do walk (markers, safe mode, `.pyc`, `__pycache__`, refuse de `.airflowignore`) |
| dagproc-child (`DagSerialization.to_dict` + `next_dagrun*` + specs/descoberta de bundles no interpretador da imagem) | `scripts/dagproc_child.py` | **done (U4 + baseline de U3)** | `harness/dagproc/parse.sh`: 122/122 documentos idênticos ao `serialized_dag`; `harness/dagproc/next-run.sh`: 29 exatos, 9 dentro de um período, 84 nulos corretos; `bundles.sh`: 4 specs = 4 rows, 71/71 arquivos, 7 plugins sem DAG |
| dagproc (manager: job/heartbeat, bundles, parse child, persistência, next slots, stale, import errors/warnings, `airflow dag-processor`) | `crates/airflow-dagproc` | **done (U5 + U6 parcial, com priority parse)** | `harness/dagproc/daemon.sh`: 122 dags, 122 hashes, 122 versões, 2 warnings, 0 diferenças; `errors.sh`: 1 import_error + 3 warnings iguais; `priority.sh`: fila drenada sem churn; `callbacks.sh`: callback de DAG executado |
| serialized (`serialized_dag`/`dag_version`/`dag_code` com os 3 ramos) | `crates/airflow-serialized` | **done (U2, write)** | 122 versões 1, 122 hashes (os `deadline_alert` são reescritos/reusados), idempotente, in-place e versão 2 sob TI pinada |
| daghash (`SerializedDagModel.hash` canônico) | `crates/airflow-daghash` | **done (U2, hash)** | 121/122 `dag_hash` do seed (1 linha de deadline é irreprodutível pelo próprio reference) |
| dagrow (projeção `serialized_dag.data` → colunas estáticas de `dag`, e o write de `dag`/`dag_tag`) | `crates/airflow-dagrow` | **done (U1 + write do U2)** | 98/122 linhas idênticas em todas as colunas; 122/122 com `deadline` (1) e `asset_expression` ids (23) documentados; `harness/dagproc/write.sh` grava os 122 + 233 tags num DB recém-migrado e bate o golden
| timetable (cron/delta/none) | `crates/airflow-timetable` | **done (U3)** | 123 casos suportados do golden (932 cadeias, 1.472 runs); asset/partição/custom = `Unsupported` |
| readiness (trigger rules, prev run, retry period) | `crates/airflow-readiness` | **done (U4)** | 7.568 casos contra o `TriggerRuleDep`/`PrevDagrunDep`/`NotInRetryPeriodDep` do original, 100 % |
| executor (envelope Celery, token de workload, publish/poll) | `crates/airflow-executor` | **done** | frame igual ao fixture; o worker Python real consumiu a mensagem publicada pelo crate e a TI virou `success` |
| worker (W1/W2: decode + bridge Python por task, local em produção, N slots; W4: pidbox `ping`, `airflow celery worker`) | `crates/airflow-worker` | **W1/W2/W3/W4 parcial** | canário completo com o worker Rust (`harness/worker/run.sh`); `harness/worker/pidbox.sh` faz o healthcheck passar; `local.sh` roda o canário com o bridge no namespace do worker; `concurrency.sh` prova 4 slots em paralelo |
| execution (`/run`, `/state`, `/heartbeat`, `/rtif`, `/xcoms`, `/variables`, `/connections/{id}`, `/dags/{id}`, `/dag-runs` GET/POST[+state], `skip-downstream`, `rendered-map-index`, `previous-successful-dagrun`, `/store/ti` e `/store/asset` state stores, `/assets/*`, `/asset-events/*`, `dag-runs/{count,previous}`, `task-reschedules/{ti}/start_date`, `/hitlDetails/{ti}`, `/state awaiting_input`, `task-instances/{count,states,breadcrumbs,previous}`, `dag-run-note`, `delete xcom`, `health/ping`, `validate-inlets-and-outlets`) | `crates/airflow-execution` | **done (E1–E17)** | canário completo com o worker Python apontado para o port (`harness/execution/run.sh`) bate o golden; `harness/execution/secrets.sh` compara os segredos byte a byte e prova interop de escrita; `harness/execution/routes.sh` compara as rotas do supervisor; `trigger.sh` compara o TriggerDagRunOperator; `state-store.sh` e `asset-state-store.sh` provam os KVs com interop; `assets.sh` compara as buscas; `dag-runs.sh` as queries de runs; `asset-events.sh` as leituras de eventos; `reschedules.sh` o start date; `hitl.sh` o ciclo de aprovação e o sweep de timeout; `routes.sh` as leituras da TI |
| triggerer (job row/heartbeat, `assign_unassigned`, child Python por trigger, `submit_event`/`submit_failure`, `clean_unused`, `airflow triggerer`) | `crates/airflow-triggerer` | **done (W5 parcial)** | `harness/triggerer/run.sh`: o canário com o triggerer nativo bate o golden e `deferrable=success\|try=1` nos dois stacks |
| scheduler (job row, criação de runs agendados, start, `_get_ready_tis`, pool/lock, publish, adoção/reset, trigger timeout, stuck queued, draining, heartbeat timeout, `up_for_reschedule`, HITL timeout sweep) | `crates/airflow-scheduler` | **done (U5–U9 parcial)** | `harness/scheduler/run.sh` troca o scheduler original pelo Rust e o canário bate o mesmo golden; readiness real e `retry_at` persistido; `airflow scheduler --num-runs` nativo; `harness/scheduler/drain.sh`, `heartbeat.sh` e `reschedule.sh` comparam drain, TI sem heartbeat e reschedule |
| conn (`/pools`, `/variables`, `/connections` e os writes POST/GET/PATCH/DELETE de pools/variables/connections) | `crates/airflow-conn` | **done (fase 4 parcial; `update_mask`/bulk abertos)** | replay + `harness/api/writes.sh` A/B (pools, variables e connections, incluindo os casos que declinam) |
| assets (`/assets`, `/assets/{id}`, `/assets/{id}/queuedEvents`, `/assets/aliases`, `/assets/aliases/{id}`, `/assets/{id}/state-store`, `/assets/events`, `/dags/{dag}/dagRuns/{run}/upstreamAssetEvents`) | `crates/airflow-assets` | **done** | golden do seed nativo (34 assets + 2 aliases + detalhe/queuedEvents); `asset-state-store.sh` 22 chamadas e `upstream-events.sh` 27 chamadas (eventos upstream + `/assets/events` com os filtros da UI) |
| ops (`/importErrors`, `/eventLogs`, `/jobs`, `POST /backfills[+dry_run]`, `/backfills[+{id}[/dag_runs|/pause|/unpause|/cancel]]`, `airflow jobs check`) | `crates/airflow-ops` | **done** | replay para erro/empty; jobs com linhas reais conferido A/B (ids/heartbeat normalizados); `backfills.sh` 18 chamadas + 2 dumps e `backfills-create.sh` 15 chamadas + 5 dumps e `deadlines.sh` 4 referências + `VariableInterval` cifrado e `scheduler/deadlines.sh` o miss/contexto |
| dags extras (`/dagWarnings`, `favorite`/`unfavorite`, `DELETE /dagRuns/{run}`, XCom por chave) | `crates/airflow-dags` | **done** | `harness/api/{dag-warnings,favorites,run-delete,xcom}.sh` A/B |
| metadata (`/plugins`, `/providers`) | `crates/airflow-dags` + child | **done** | `harness/api/plugins.sh`: as listas, paginação, `Viewer` 403 e os 422; idêntico (child no ambiente do api-server) |
| UI (`/ui` shell + fallback SPA, `/static/*` do dist 3.4.0, `RUST_UI_DIST`) | `crates/airflow-api-server` | **done** | `harness/api/ui.sh`: 7 linhas idênticas (shell 593 B, bundle 6,4 MB, 404) |
| auth (JWT HS512, `aud`/`iss`/`exp`, fail closed, `POST /auth/token` com scrypt/pbkdf2, autorização FAB por rota) | `crates/airflow-auth` + `crates/airflow-fab` | **done (login/autorização; multi-team aberto)** | casos 401/403 do corpus + teste de regressão + `harness/api/auth.sh` A/B (16 linhas, interop do token) + `harness/api/{users,session,permissions}.sh` (`users create`, login/redirects/cookie, `/ui/auth/*` e as 30 chamadas do Viewer) |

Unidades candidatas (nomes definitivos na revisão de design):

- `cli-config-list`, `cli-version`, `cli-db-migrate`, `cli-users-create`, `cli-jobs-check`,
  `cli-dags-list`, `cli-tasks-state`
- `http-monitor-health`, `http-version`, `http-config`, `http-dags`, `http-dag-runs`,
  `http-task-instances`, `http-xcom`, `http-logs`, `http-pools`, `http-variables`,
  `http-connections`, `http-jobs`
- `config-precedence`, `fernet`, `schema-migrations`
- `dag-parse` (serialized_dag), `scheduler-loop`, `celery-broker`, `execution-api`, `triggerer`
- `cron-timetable`, `retry-policy`, `pool-queue`

## Perguntas abertas

1. Duas tabelas que aparecem no stack (75) e não após `db migrate` isolado (73) — research `postgres-schema`.
2. `task-sdk/` e `shared/` não foram analisados (fora dos 4 roots da Fase 0).
3. O stack de referência foi **mutado pelas pesquisas** (2 dag runs extras, 1 TI iniciada à mão,
   uma variable de probe apagada). Antes de qualquer gravação: `docker compose -p airflow-original
   down -v` e subir de novo, para o seed e o corpus partirem de um estado conhecido.

## Baseline de recurso (ADR-018)

Preencher no primeiro checkpoint com daemons: RSS em repouso e de pico por serviço, CPU média,
latência scheduling e latência de fila, original × Rust, mesmo host e mesmo DAG canário. Vazio até lá.

## Fora de escopo (v1)

KubernetesExecutor, HA, multi-tenant/teams, providers além de core/fab/celery/postgres, perfis
`flower` e `airflow-cli`, DAG bundles git/remotos, assets/backfill/HITL/deadlines, coordinators
nativos (ADR-005), UI nova.
