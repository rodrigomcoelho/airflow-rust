# MAP — plano e estado do port

Atualizado: 2026-12-04. Este arquivo é o plano e o estado do port; a prova medida é o replay e os
goldens do `harness/`. Não copie conteúdo de `DECISIONS.md` para cá.

## Objetivo

Substituto em Rust do stack do Apache Airflow 3.4.1 definido por `compose.reference.yaml`:
api-server (API v2 + UI), scheduler, dag-processor, worker Celery, triggerer, init; PostgreSQL 16
com o schema 3.4.1; Redis 7.2 como broker; CLI `airflow` com os comandos do compose; contrato
`airflow.sdk` para autores de DAG e `/execution/` entre worker e api-server.

Referência: `reference/airflow` @ `d598b0dce41b5718769a4162c76da183246ab84b` (tag 3.4.1), somente leitura.
Barra: `app replay` 100% no original e depois no front door; `gate` verde por unit; dump normalizado
do PostgreSQL equivalente. Sem tolerância numérica. `app lift` só com fallback 0.

## ADRs

Índice em [`DECISIONS.md`](DECISIONS.md). `accepted` (2026-11-19): ADR-001…009, ADR-016, ADR-019.
`accepted` (2026-12-04): ADR-107…123 (UI Dioxus). `proposed`: ADR-010…015, ADR-017, ADR-018, ADR-033.

**Restrição imutável (ADR-019)**: DAGs e tasks do usuário continuam em Python, rodando em CPython
embutido no dag-processor e no worker. O port nunca troca o formato de autoria.

## Fases (proposta, não aprovada)

| fase | escopo | prova | estado |
|---|---|---|---|
| 0 | verdade montada: reference pinado, `.venv` 3.4.1, stack original saudável, análise e diagnóstico | comandos da Fase 0 | **done** (2026-11-19) |
| 1 | harness: corpus HTTP/CLI, `run-original-stack.sh`, reset por `seed_template`, `app record` + `replay` 100% no original | `app replay` | **done** |
| 1b | camada B: canário (Bash, XCom, retry, deferrable) com golden scriptado | `harness/canary/run.sh` | **done** |
| 2 | front door: `crates/airflow-api-server` (axum) + binário `airflow`; proxy/exec para o original | `app replay` HTTP e CLI | **done** (HTTP 327/327 fallback 99,1%; CLI 183/183 fallback 99,5%) |
| 3 | leitura: config, `db migrate`, famílias `dags` (+ writes de dag/run/TI/clear, `/dagSources`, tries, `/jobs`, `/eventLogs`, `/dagVersions`, `/assets` quando o crate fechar) | casos verdes | **done** (HTTP 387/387, fallback 57,4 %) |
| 4 | escrita: `users create`, connections/variables/pools writes | casos + dump | open (as escritas de dags estão na fase 3) |
| 5 | DAG: dag-processor (parse + serialized_dag + dag_bundle + dag_version), `dags list` | caso do canário | **U1–U5 done**; U6 parcial (import errors/warnings + priority parse + execução e criação de callbacks); deadline: rows/scheduler/triggerer executados; o executor usa um child do scheduler (ADR-099) |
| 6 | schedule: scheduler nativo (run manual → scheduled → queued → worker), depois runs agendados/pools/concorrência/retries | dump + canário | **U5/U6 done** (canário, run agendado, callbacks de DAG/task e backfills batem o golden com o scheduler Rust); U7–U9 abertos |
| 7 | execução: worker + fila + Execution API + XCom + logs de task + triggerer | canário ponta a ponta | **runtime todo nativo** (`harness/canary/all-native.sh`: scheduler + worker + Execution API + triggerer Rust batem o golden; ADR-063) |
| 7b | executor nativo: publica `execute_workload` no Redis (kombu/Celery) e lê `celery_taskmeta` | frame do Redis + worker real consome | **done** |
| 8 | UI assets e logs via API | casos HTTP | **done** (UI 3.4.1 servida pelo api-server Rust) |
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
| db (`GET /api/v2/monitor/health`, DSN, pool) | `crates/airflow-db` | **done** (health) | replay HTTP 327/327; testes da unit; health lê só jobs vivos sem `end_date` mais o último unfinished (dedupe por id, ordem de heartbeat, `NULLS LAST`), com `crates/airflow-db/tests/health.rs` contra Postgres de scratch |
| config (`config list`, `config get-value`, 403 de `/api/v2/config`) | `crates/airflow-config` | **done** | HTTP 327/327 fallback 89,3 %; CLI 172/172 fallback 73,8 % |
| migrate (`db migrate`, schema golden + stamp) | `crates/airflow-db` | **done** | `scripts/check-schema-parity.sh`: 75 tabelas, heads b4f1a7d2c903/20f2f9e27083 |
| dags (`/dags`, `/dags/{id}`, `/details`, `/tasks`, `/dagVersions[+{n}]`, `/dagRuns`, `/taskInstances[+{task}]`, `hitlDetails[+tries]`, `state-store[+{key}] (task e asset)`, `logs/{try}` e `externalLogUrl/{try}`, `dependencies`, `xcomEntries`, `dagTags`, `dagBundles`, `dagStats`, `PATCH /dags/{id}`, `POST /dagRuns`, `PATCH /dagRuns/{run}`, `POST /dagRuns/{run}/clear`, `POST /clearDagRuns`, `POST /clearPartitions`, `GET /dagVersions/diff`, `GET /taskInstances/{task}/links`, `PATCH /taskInstances/{task}[+/dry_run]`, `GET /dagRuns/{run}/wait`, `PATCH /taskGroupInstances/{group}[+/dry_run]`, `POST /clearTaskInstances`, `/dagSources/{id}`, `/taskInstances/{task}/tries[+{n}]`, `PUT /parseDagFile/{token}`, `POST /assets/{id}/materialize`) | `crates/airflow-dags` | **done** | HTTP 387/387 fallback 0 %; canário dispara, espera, limpa, patcheia note/estado e lê o histórico de tries; `harness/api/hitl-details.sh` compara 34 leituras de HITL e `task-state-store.sh` 47 leituras/escritas do state store e `logs.sh` 63 leituras de log (inclui header `Airflow-Continuation-Token`, continuação por `token`, log servers do worker e do triggerer e escopo do `externalLogUrl`) e `dependencies.sh` 13 leituras e `clear-run.sh` 7 chamadas + 4 dumps e `bulk-clear.sh` 9 chamadas + 5 dumps e `clear-partitions.sh` 15 chamadas + 2 dumps e `dag-version-diff.sh` 24 chamadas (inclui mapped) e `extra-links.sh` 10 chamadas e `asset-state-store.sh` 22 chamadas e `parse.sh` 5 chamadas + 4 dumps e `materialize.sh` 5 chamadas + 3 dumps e `list-mapped.sh` 45 chamadas (inclui detail/tries/try/dependencies/links/logs com `region_id`/`region_index` numa região dinâmica real, a resolução nativa do `TaskCoordinateResolver` por `map_index` só, o 400 Select do loop, o metadata de loop (`in_loop`/`loop_iteration`) em detail/tries/try de um loop real, o 404 de coordenadas e o 409 de produtores ambíguos, além dos 400/422 de escopo) e `task-instance-dry-run.sh` 14 blocos e `dag-run-wait.sh` 23 blocos e `task-group-patch.sh` 19 blocos e `tasks.sh` 4 leituras (defaults de cliente, display name e details na última versão) e `dag-details.sh` 2 respostas (`default_args` e durações); diferença deliberada: um `default_args` com asset, timezone, `relativedelta` ou pod fora de `pod_override` dá 500 no 3.4.1 e aqui volta na forma armazenada, para não quebrar as páginas do Dag na UI Rust |
| cli_dags (`airflow dags list`, o renderer `SimpleTable` e `pools|connections|variables list`) | `crates/airflow-cli-dags` | **done** | tabela byte-idêntica (rich `SimpleTable`); CLI 183/183 fallback 72,7 % |
| bundle (`dag_bundle` sync/desativação, walk com sufixo/`__pycache__`/sniff) | `crates/airflow-bundle` | **done (U3 parcial)** | `harness/dagproc/bundles.sh`: 4 bundles ativos iguais ao seed + sync num DB migrado; testes do walk (markers, safe mode, `.pyc`, `__pycache__`, refuse de `.airflowignore`) |
| dagproc-child (`DagSerialization.to_dict` + `next_dagrun*` + specs/descoberta de bundles no interpretador da imagem) | `scripts/dagproc_child.py` | **done (U4 + baseline de U3)** | `harness/dagproc/parse.sh`: 122/122 documentos idênticos ao `serialized_dag`; `harness/dagproc/next-run.sh`: 29 exatos, 9 dentro de um período, 84 nulos corretos; `bundles.sh`: 4 specs = 4 rows, 71/71 arquivos, 7 plugins sem DAG |
| dagproc (manager: job/heartbeat, bundles, parse child, persistência, next slots, stale, import errors/warnings, `airflow dag-processor`) | `crates/airflow-dagproc` | **done (U5 + U6 parcial, com priority parse)** | `harness/dagproc/daemon.sh`: 122 dags, 122 hashes, 122 versões, 2 warnings, 0 diferenças; `errors.sh`: 1 import_error + 3 warnings iguais; `priority.sh`: fila drenada sem churn; `callbacks.sh`: callback de DAG executado |
| serialized (`serialized_dag`/`dag_version`/`dag_code` com os 3 ramos) | `crates/airflow-serialized` | **done (U2, write)** | 122 versões 1, 122 hashes (os `deadline_alert` são reescritos/reusados), idempotente, in-place e versão 2 sob TI pinada; throttle de `min_serialized_dag_update_interval` só dentro da mesma `bundle_version` (golden cobre v1→v2; o dagproc nativo ainda passa `None`, então bundles versionados seguem sem threading) |
| daghash (`SerializedDagModel.hash` canônico) | `crates/airflow-daghash` | **done (U2, hash)** | 121/122 `dag_hash` do seed (1 linha de deadline é irreprodutível pelo próprio reference) |
| dagrow (projeção `serialized_dag.data` → colunas estáticas de `dag`, e o write de `dag`/`dag_tag`) | `crates/airflow-dagrow` | **done (U1 + write do U2)** | 98/122 linhas idênticas em todas as colunas; 122/122 com `deadline` (1) e `asset_expression` ids (23) documentados; `harness/dagproc/write.sh` grava os 122 + 233 tags num DB recém-migrado e bate o golden
| timetable (cron/delta/none) | `crates/airflow-timetable` | **done (U3)** | 123 casos suportados do golden (932 cadeias, 1.472 runs); asset/partição/custom = `Unsupported` |
| readiness (trigger rules, prev run, retry period) | `crates/airflow-readiness` | **done (U4)** | 7.568 casos contra o `TriggerRuleDep`/`PrevDagrunDep`/`NotInRetryPeriodDep` do original, 100 % |
| executor (envelope Celery, token de workload, publish/poll) | `crates/airflow-executor` | **done** | frame igual ao fixture; o worker Python real consumiu a mensagem publicada pelo crate e a TI virou `success` |
| worker (W1/W2: decode + bridge Python por task, local em produção, N slots; W4: pidbox `ping`, `airflow celery worker`) | `crates/airflow-worker` | **W1/W2/W3/W4 parcial** | canário completo com o worker Rust (`harness/worker/run.sh`); `harness/worker/pidbox.sh` faz o healthcheck passar; `local.sh` roda o canário com o bridge no namespace do worker; `concurrency.sh` prova 4 slots em paralelo |
| execution (`/run`, `/state`, `/heartbeat`, `/rtif`, `/xcoms`, `/variables`, `/connections/{id}`, `/dags/{id}`, `/dag-runs` GET/POST[+state], `skip-downstream`, `rendered-map-index`, `previous-successful-dagrun`, `/store/ti` e `/store/asset` state stores, `/assets/*`, `/asset-events/*`, `dag-runs/{count,previous}`, `task-reschedules/{ti}/start_date`, `/hitlDetails/{ti}`, `/state awaiting_input`, `task-instances/{count,states,breadcrumbs,previous}`, `dag-run-note`, `delete xcom`, `health/ping`, `validate-inlets-and-outlets`) | `crates/airflow-execution` | **done (E1–E17)** | canário completo com o worker Python apontado para o port (`harness/execution/run.sh`) bate o golden; `harness/execution/secrets.sh` compara os segredos byte a byte e prova interop de escrita; `harness/execution/routes.sh` compara as rotas do supervisor; `trigger.sh` compara o TriggerDagRunOperator; `state-store.sh` e `asset-state-store.sh` provam os KVs com interop; `assets.sh` compara as buscas; `dag-runs.sh` as queries de runs; `asset-events.sh` as leituras de eventos; `reschedules.sh` o start date; `hitl.sh` o ciclo de aprovação e o sweep de timeout; `routes.sh` as leituras da TI |
| triggerer (job row/heartbeat, `assign_unassigned`, child Python por trigger, `submit_event`/`submit_failure`, `clean_unused`, `airflow triggerer`) | `crates/airflow-triggerer` | **done (W5 parcial)** | `harness/triggerer/run.sh`: o canário com o triggerer nativo bate o golden e `deferrable=success\|try=1` nos dois stacks; na retomada os kwargs plaintext legados são cifrados com `core.fernet_key` (JSON inválido/erro fica plaintext para a próxima passada) e `clean_unused` limpa `trigger_id` de TI com state NULL ou diferente de `deferred` (testes da unit + `tests/cleanup.rs` em Postgres de scratch) |
| scheduler (job row, criação de runs agendados, start, `_get_ready_tis`, pool/lock, publish, adoção/reset, trigger timeout, stuck queued, draining, heartbeat timeout, `up_for_reschedule`, HITL timeout sweep) | `crates/airflow-scheduler` | **done (U5–U9 parcial)** | `harness/scheduler/run.sh` troca o scheduler original pelo Rust e o canário bate o mesmo golden; readiness real e `retry_at` persistido; `airflow scheduler --num-runs` nativo; `harness/scheduler/drain.sh`, `heartbeat.sh` e `reschedule.sh` comparam drain, TI sem heartbeat e reschedule; `[scheduler] only_idle` lido da config com flag tri-state `-i`/`--only-idle`/`--no-only-idle` (`-n`/`--num-runs`), contando passes ociosos (nenhum TI enfileirado; o loop Rust não processa eventos de executor) com reset em atividade e aviso/erro sem limite positivo (testes da unit) |
| conn (`/pools`, `/variables`, `/connections` e os writes POST/GET/PATCH/DELETE de pools/variables/connections) | `crates/airflow-conn` | **done (fase 4 parcial; `update_mask`/bulk abertos)** | replay + `harness/api/writes.sh` A/B (pools, variables e connections, incluindo os casos que declinam) |
| assets (`/assets`, `/assets/{id}`, `/assets/{id}/queuedEvents`, `/assets/aliases`, `/assets/aliases/{id}`, `/assets/{id}/state-store`, `/assets/events`, `/dags/{dag}/dagRuns/{run}/upstreamAssetEvents`) | `crates/airflow-assets` | **done** | golden do seed nativo (34 assets + 2 aliases + detalhe/queuedEvents); `asset-state-store.sh` 22 chamadas e `upstream-events.sh` 27 chamadas (eventos upstream + `/assets/events` com os filtros da UI) |
| ops (`/importErrors`, `/eventLogs`, `/jobs`, `POST /backfills[+dry_run]`, `/backfills[+{id}[/dag_runs|/pause|/unpause|/cancel]]`, `airflow jobs check`) | `crates/airflow-ops` | **done** | replay para erro/empty; jobs com linhas reais conferido A/B (ids/heartbeat normalizados); `backfills.sh` 18 chamadas + 2 dumps e `backfills-create.sh` 15 chamadas + 5 dumps e `deadlines.sh` 4 referências + `VariableInterval` cifrado e `scheduler/deadlines.sh` o miss/contexto |
| dags extras (`/dagWarnings`, `favorite`/`unfavorite`, `DELETE /dagRuns/{run}`, XCom por chave) | `crates/airflow-dags` | **done** | `harness/api/{dag-warnings,favorites,run-delete,xcom}.sh` A/B |
| metadata (`/plugins`, `/providers`) | `crates/airflow-dags` + child | **done** | `harness/api/plugins.sh`: as listas, paginação, `Viewer` 403 e os 422; idêntico (child no ambiente do api-server) |
| UI (`/ui` shell + fallback SPA, `/static/*` do dist 3.4.1, `RUST_UI_DIST`) | `crates/airflow-api-server` | **done** | `harness/api/ui.sh`: 7 linhas idênticas (shell 593 B, bundle 6,4 MB, 404) |
| auth (JWT HS512, `aud`/`iss`/`exp`, fail closed, `POST /auth/token` com scrypt/pbkdf2, autorização FAB por rota; login do SimpleAuthManager em `airflow_auth::simple` e autorização por role nas rotas REST) | `crates/airflow-auth` + `crates/airflow-fab` | **done (login/autorização; multi-team parcial: pools/variables/connections, leituras de Dags e `/ui/teams`)** | casos 401/403 do corpus + teste de regressão + `harness/api/auth.sh` A/B (16 linhas, interop do token) + `harness/api/token.sh` (tokens recusados contra o 3.4.1, conta desativada e limpeza do cookie inválido inclusas: 858 respostas, e 147 recusas das server functions) + `harness/api/simple-auth.sh` (SimpleAuthManager contra o 3.4.1: login em 3 configurações, o que cada role lê e escreve, as server functions da UI Rust por role e no admin anônimo, e em multi-team as leituras nativas de Dags por time) + `harness/api/teams-admin.sh` (pools/variables/connections e `/ui/teams` por role em duas teams, inclui Viewer e Op sem team, 155 respostas byte a byte e 0 fallbacks) + `harness/api/{users,session,permissions}.sh` (`users create`, login/redirects/cookie, `/ui/auth/*` e as 30 chamadas do Viewer) |

Unidades candidatas (nomes definitivos na revisão de design):

- `cli-config-list`, `cli-version`, `cli-db-migrate`, `cli-users-create`, `cli-jobs-check`,
  `cli-dags-list`, `cli-tasks-state`
- `http-monitor-health`, `http-version`, `http-config`, `http-dags`, `http-dag-runs`,
  `http-task-instances`, `http-xcom`, `http-logs`, `http-pools`, `http-variables`,
  `http-connections`, `http-jobs`
- `config-precedence`, `fernet`, `schema-migrations`
- `dag-parse` (serialized_dag), `scheduler-loop`, `celery-broker`, `execution-api`, `triggerer`
- `cron-timetable`, `retry-policy`, `pool-queue`

## UI Dioxus

Status 2026-12-04: plano aceito (ADR-107…123), nenhuma unit iniciada; todas as units abaixo estão
`open`. A prova da seção é o gate de ADR-122: suíte Playwright adaptada do upstream verde sobre o
deployment misto, ≤0,1% de diferença de pixels e estilos computados, por rota, com fixture fixa.

**Objetivo**: substituir a UI React do Airflow 3.4.1 por uma UI Dioxus fullstack (SSR + hydration +
server functions) com paridade funcional e visual "muito, muito próxima", nas mesmas URLs da raiz
do deployment, mantendo compatibilidade de plugins. Migração família de rotas por família, com
fallback de página inteira para o React nas rotas e tabs ainda não portadas. Rust puro fora da ilha
React de plugins. Pesquisa: [`docs/research/ui-route-inventory.md`](research/ui-route-inventory.md),
[`ui-dioxus-fullstack.md`](research/ui-dioxus-fullstack.md),
[`ui-heavy-widgets.md`](research/ui-heavy-widgets.md),
[`ui-visual-parity.md`](research/ui-visual-parity.md),
[`ui-plugins-and-ui-switch.md`](research/ui-plugins-and-ui-switch.md),
[`ui-token-tables.md`](research/ui-token-tables.md).

**ADRs da UI**: índice em [`DECISIONS.md`](DECISIONS.md) — ADR-107 (paridade), ADR-108 (Dioxus
fullstack 0.7.x), ADR-109 (família de rotas + fallback), ADR-110 (ilha React de plugins), ADR-111
(Rust puro e widgets), ADR-112 (i18n), ADR-113 (pin 3.4.1), ADR-114 (paralelismo e PRs), ADR-115
(`[rust_ui] mode`), ADR-116 (URLs, assets e server functions), ADR-117 (fallback de capability),
ADR-118 (BFF em `airflow-api-core`), ADR-119 (SSR, cookies e refresh JWT), ADR-120 (cores e tema),
ADR-121 (CSS, primitives, chrono e build), ADR-122 (gate por rota), ADR-123 (Pools e ondas).

### Unidades de fundação

| id | rotas/escopo | depends_on | size | estado |
|---|---|---|---|---|
| FND-01 `api` | cliente tipado + modelos gerados do OpenAPI 3.4.1, query keys, erros, cookie/token | — | XL | **partial** (`airflow-ui-api` + `airflow-ui::data`: 74 server functions tipadas em `data/server_fns`, 129 query keys e 22 chaves de localStorage pinadas por teste, aliases/redirects, sentinela `~`, erros 401/403 e cookie/token nativo; falta o codegen completo: os DTOs seguem transcritos à mão, mas `tests/openapi_drift.rs` pina 116 dos 118 structs e os 4 enums contra o OpenAPI 3.4.1 vendorizado (v2 + UI), além das 59 operações portadas; 2 structs BFF não têm schema) |
| FND-02 `theme` | tokens Chakra → CSS vars (oklch, 16 estados, dark/light, RTL, tipografia, spacing, radii) | — | XL | **done** (2026-12-14; `airflow-ui-kit::theme`: `tokens.css` com 557 tokens base + 303 semânticos por modo, os 16 estados, tipografia/spacing/radii/breakpoints pinados por `tests/tokens.rs`, overrides `theme.tokens`/`theme.globalCss` e `<html lang dir>` aplicado; RTL coberto por `harness/ui-parity/routes/rt-rtl-ar.json` com a variante `ar` (light) em `/dags`, `/pools` e `/connections`; declarações de direção convertidas para lógicas onde o Chakra é direction-aware e mantidas físicas onde a referência 3.4.1 também é (calendário e `margin-right` inline, badge externo de plugin); rotas de detalhe em `ar` ficam para FND-03 porque `render_duration` ainda usa unidades em inglês, ex.: `48s` vs `48 ث`) |
| FND-03 `i18n` | 21 locales × 10 namespaces, plurais, `$t`, RTL, detecção | — | L | **partial** (`airflow-ui-i18n` embute os 21 locales × 10 namespaces, resolver i18next-compatible com `$t`, contexto, plural/número ICU4X, fallback `en`, detecção/normalização e RTL; o shell troca locale, persiste e aplica `dir`; plugin locales: o shell lê `/static/i18n/languages.json` no browser depois da hidratação, aceita os códigos de plugin no `set_language` e carrega os 10 bundles de namespace pelas rotas `/static/i18n/locales/*` do fallback Python. As durações narrow `d`/`h`/`m`/`s`/`ms` saem do `airflow-ui-i18n::format_duration` com os padrões narrow de unidade e lista do ICU4X, no mesmo formato de `renderDuration` do React 3.4.1; a paridade ganhou rotas de task-instance em `ar` (`rt-rtl-ar.json`) e `/dag_runs` em `de` (`rt-ltr-de.json`). O tempo relativo (`getRelativeTime`) sai de `airflow_ui_kit::relative_time`, que mantém as bandas do React e formata via `airflow-ui-i18n::format_relative_time` (`RelativeTimeFormatter` long com `Numeric::Auto` do ICU4X); bundles e HITL passam o locale do shell e `/dag_bundles` ganhou variantes `de`/`ar` na paridade (`rt-28-dag-bundles.json`). Os 31 call sites em `src/pages` que passavam `TableLabels::default()`/`FilterBarLabels::default()` (28+3) agora usam os helpers compartilhados `shell::table_labels`/`shell::filter_bar_labels`; os 6 labels de paginação/seleção fixos em `dags` ficam em inglês de propósito porque o React 3.4.1 os renderiza em inglês e não tem chaves para eles) |
| FND-04 `data` | cache de query, polling, invalidação, bootstrap SSR, 401/403 | FND-01 | L | **done** (cache TanStack-shaped por app com staleTime de 5 min, retry 3× em rede/5xx/429, `placeholderData`, invalidação por operação, `AutoRefresh` com as regras de paused/pending, `use_server_future` no SSR e reações 401/403 + refresh JWT; limites documentados: sem dedupe de fetch em voo, sem evicção `gcTime` e sem retry de mutation) |
| FND-05 `shell` | BaseLayout, Nav, DagsLayout, Error; idioma/timezone/token/logout; slot base de plugin | FND-02, FND-03, FND-04, FND-18 | L | **done** (`airflow-ui::shell`: BaseLayout, Nav, DagsLayout, ErrorPage, modais de idioma/timezone/token/logout; token nativo em `/ui/api/auth/token` (`data/server_fns/shell.rs`); slot `base` via `plugins::PluginSlot`; entradas de plugin no nav (`destination: nav`, categorias, legacy FAB) a partir do catálogo e versão no menu Docs; toaster global único em `App` (`shell::ShellToaster` + `use_toaster`, viewport fora do router; placement bottom-end, duração 5 s, estilos do kit e `pauseOnPageIdle` pausando o timer com a aba oculta), então o erro do token vira toast (`tokenGeneration.errorTitle`/descrição) como no React 3.4.1 e não aparece mais dentro do modal; as filas locais de página (Dags, Pools, Connections, Variables, Runs, Assets/Asset detail) migraram para a fila global e foram removidas, o `forbidden_notice` genérico de mutação 403 vira um único toast `error` (`errors.forbidden.title`/description) com o timer da shell e o formulário de Required Actions usa a fila global para sucesso/erro) |
| FND-06 `table` | DataTable: tabela/cards, paginação, multi-sort, colunas por `modelName`, seleção, expandir | FND-02, FND-08 | L | **done** (`airflow-ui-kit::table`: DataTable com tabela/cards, paginação offset/cursor, multi-sort com persistência por pathname, colunas por `modelName`, seleção, sub-linhas expansíveis, skeletons/empty/error e slot `filter_actions`; `tests/table.rs` e `tests/table_state.rs`) |
| FND-07 `filters` | FilterBar/SearchBar/advanced search, presets, padrões texto/prefixo, sync de URL | FND-02, FND-04, FND-08 | XL | **done** (`airflow-ui-kit::filters`: FilterBar/SearchBar/AdvancedSearchToggle/PresetFiltersMenu e editores text/select/multiselect/number/boolean/date-range/tags/run-state, `*_pattern` vs `*_prefix_pattern`, match mode, presets em localStorage e `apply_filter_values` removendo offset/cursor; limite: as opções de tags vêm da página, não há query paginada no componente) |
| FND-08 `cells` | StateBadge/StateIcon, Time, DurationCell, ActionBar, Toaster, ErrorAlert, modal de confirmação | FND-02 | M | **done** (`airflow-ui-kit::components`: StateBadge/StateIcon para todos os estados, Time com timezone e tooltip UTC, DurationCell arredondada/exata, ActionBar, Toaster, ErrorAlert e ConfirmationModal; `tests/components.rs`) |
| FND-09 `detail-shell` | DetailsLayout, tabs, breadcrumbs, switchers, grid/gantt/graph, pause/trigger, contexto de plugin | FND-04, FND-05, FND-06, FND-08, FND-10, FND-11, FND-12 | XL | **done** (`airflow-ui::detail`: shell + `/ui/api/detail/*`; gantt montado com spans do summary, `/ui/gantt` BFF pendente; estrutura do graph via prop até FND-11; gallery `detail_gallery`; o harness compara breadcrumb, switch de pausa, aba ativa e ícones de stat sem máscara nas rotas de detalhe) |
| FND-10 `grid` | grade run × task: virtualização, grupos, NDJSON `ti_summaries`, ceiling de paginação | FND-04, FND-08, FND-19 | XL | **done** (`airflow-ui-widgets::grid`, BFF em `airflow-api-core` e rota NDJSON crua em `/ui/api/grid/ti_summaries`) |
| FND-11 `graph` | layout ELK no servidor, SVG pan/zoom/minimap, edges, grupos, filtros, dark | FND-04, FND-08 | XL | **done** (`airflow-ui-widgets::graph`: ELK, SVG com pan/zoom/minimap, labels, grupos, estados de TI; BFF `/ui/api/graph/structure` sobre `airflow-api-core::ui::structure` com paridade do 3.4.1; detail shell monta o Graph panel; gallery `graph_gallery`) |
| FND-12 `gantt` | timeline SVG/CSS, tries, eixo, scroll compartilhado com o Grid | FND-04, FND-08 | M | **done** (2026-12-06) |
| FND-13 `logs` | viewer virtualizado, ANSI, log estruturado, filtros, busca, copiar/download, link externo | FND-02, FND-04, FND-08 | XL | **done** (2026-12-06) |
| FND-14 `code` | viewer read-only + diff, syntax highlight, line numbers, wrap | FND-02 | M | **done** (2026-12-05) |
| FND-15 `charts` | barras SVG: duração, tasks lentas, métricas históricas, uso de pool | FND-02 | M | **done** (2026-12-06) |
| FND-16 `markdown` | GFM, code fences, KaTeX, Mermaid (`merman`), docs de Dag/task | FND-02 | M | **done** (2026-12-05) |
| FND-17 `forms` | campos padrão/dinâmicos, validação, dirty, modal, `hook_meta` de connection | FND-02, FND-08 | L | **done** (`airflow-ui-kit::forms`: `FormField`/`FlexibleForm`/`ConfigForm` para esquema + JSON, `FormState` com validação/dirty, `FormModal`, `ConnectionTypes`/`ConnectionStandardFields` do `hook_meta`; `/connections` migrado ao `ConfigForm`; pools/variables mantêm os campos simples locais) |
| FND-18 `plugin-host` | ilha React/Chakra/Emotion, iframe, actions, `applies_to`, tabs de plugin | FND-02, FND-04 | L | done |
| FND-19 `url-contract` | 129 query keys, repetidas, 22 localStorage, aliases/redirects, sentinela `"~"` | — | M | **done** (`airflow-ui-api`: `QueryKey` + `QueryParams` (chaves repetidas, ordem, `%7E`), `StorageKey` + `UserSettings`, `aliases` e `sentinel`; landing `/`→`/dags` em `pages::dashboard`; os aliases `required_actions` e a tab default de TI renderizam no cliente e são chamados pela unit que possuir a rota (RT-05/RT-12/RT-13), sem redirect no servidor) |
| FND-20 `fullstack` | dispatcher, SSR/hydration, manifesto de ownership, fallback React, assets, auth/cookies, streaming | FND-01, FND-05, FND-18 | L | **done** (`airflow-api-server::units::airflow_ui`: `[rust_ui] mode`, gate de capability (com `core.multi_team`, as rotas de dados também vão ao Python), fallback React, `/ui/api/*`, `/static/rust-ui/*`, e `/assets/<file>` só para arquivos exatos do bundle `dx` que o `asset!` resolve sem base path; `[api] base_url` com path em runtime (`airflow-ui::base_path`, prefixo reescrito pelo front door); 2026-12-17: em `rust` mode página owned sem usuário responde 307 para `/api/v2/auth/login?next=...` e `/ui` mais `/ui/*` não-API renderizam o ErrorPage Rust ou redirecionam para login, sem servir o shell React; `airflow-ui::route_ownership` (manifesto por unit), `server` (SSR + hydration, `refresh_jwt`/cookies); o kit `Dialog` só monta o `DialogRoot` no wasm para o SSR não emitir o placeholder do `dx`; streaming = NDJSON `/ui/api/grid/ti_summaries`; SSR out-of-order não é necessário, o gate mede o DOM final) |

### Unidades de rota

| id | rotas (página) | depends_on | size | estado |
|---|---|---|---|---|
| RT-01 | `/`, `/home` (Dashboard) | FND-05, FND-08, FND-15, FND-18 | XL | **done** (SSR + hydration + stats/health/pools/deadlines/history + plugin slot; `harness/ui-parity` RT-01 owned) |
| RT-02 | `/dags` (DagsList) | FND-05, FND-06, FND-07, FND-08, FND-18 | XL | **done** (2026-12-07; SSR + hydration + BFF + CSRF; `harness/ui-parity` RT-02 owned) |
| RT-03 | `/dag_runs` (DagRuns global) | FND-05, FND-06, FND-07, FND-08, FND-18 | L | **done** (SSR + hydration; native BFF cursors/filters; bulk clear/mark/delete; parity harness RT-03) |
| RT-04 | `/task_instances` (TaskInstances global) | FND-05, FND-06, FND-07, FND-08, FND-18 | L | **done** (SSR + hydration; native BFF cursors/filters; bulk clear/mark/delete; parity harness RT-04) |
| RT-05 | `/dags/:dagId` (shell/header) | FND-09, FND-08, FND-18 | M | **done** (2026-12-08; `airflow-ui::pages::dag`: header card (schedule/latest+next run/active runs/owners/tags/version), Dag docs markdown modal, tab strip, favourite/reparse/delete actions; `OWNED_ROUTES` names the exact `/dags/:dag_id` shapes for Overview/Runs/Events/Tasks/Details plus the calendar, code/versions tabs and the legacy `required_actions` deep link, so unported tabs keep falling back; the Runs tab mounts the shared `DagRunsTable` scoped to the Dag (Dag column and DagId/Tags filters dropped, URL state on the tab path, presets kept; path-scoped read at `/ui/api/dag/{dag_id}/runs`) and the Events tab mounts the shared `EventsTable` scoped to the Dag (Dag column and Dag filter dropped, exact `dag_id` in the query, title inherited); `/dags/:dag_id/required_actions` renders the Overview with the shared `pages::hitl` HITL review modal over it and closes back to `/dags/:dag_id`; `harness/ui-parity` RT-05 route owned and `rt-05-dag-tabs.json` compares the Runs and Events tabs, while the run variant of the HITL modal is the stable empty-modal parity route; stand-ins: deadline alerts, needs-review chip and plugin header actions stay with the Dag actions units) |
| RT-06 | `/dags/:dagId` (Overview) | RT-05, FND-10, FND-15 | L | **done** (2026-12-08; time range, failed-task/failed-run trends, duration + slowest-task charts, created asset events; the Chart.js canvas row and sparklines are masked route regions and that row's body text is skipped, like the reference canvas; `DagDeadlines`/`FailedLogs` stay named omissions; `harness/ui-parity` RT-06 route owned) |
| RT-07 | `/dags/:dagId/tasks` | RT-05, FND-06, FND-07 | M | **done** (2026-12-08; task table with the reference columns, truncated task cell and the URL-backed search/operator/trigger-rule/retries/mapped filters laid out like `TaskFilters.tsx`; `harness/ui-parity` RT-07 route owned) |
| RT-08 | `/dags/:dagId/calendar` | RT-05 | XL | **done** (daily/hourly run heatmap by state, year/month navigation, total/failed modes, intensity and state legend, deadline markers, run-count tooltips and run-list links; native `/ui/calendar` reads in `airflow-api-core` with planned-run expansion from the serialized timetable; `OWNED_ROUTES` names only `/dags/:dag_id/calendar`; `harness/ui-parity` RT-08 routes owned) |
| RT-09 | `/dags/:dagId/backfills`, `.../backfills/:backfillId` | RT-05, FND-06, FND-07 | M | **done** (2026-12-09; `airflow-ui::pages::dag::backfills`: reference columns, URL-backed filters/paging, pause/unpause/cancel row actions, the slot dialog, the header in-progress badge and the trigger dialog's backfill mode/create form; native reads/writes in `airflow-api-core`; `:param` ownership of the two shapes, so the sibling tabs keep the React fallback; SSR + tests; `harness/ui-parity` RT-09 routes owned, gate green in #68) |
| RT-10 | `/dags/:dagId/code`, `/dags/:dagId/versions` | RT-05, FND-14 | L | **done** (`pages::dag::code`: version selector, parsed-at/parse-duration/bundle-version header, wrap/diff/fullscreen/copy, file location and compare mode over the FND-14 viewer; `pages::dag::versions`: base/target selects, max-changes bound and the diff tables/alerts; native reads in `airflow-api-core::ui::dag_code` and `/ui/api/dag_code/*`; both routes owned exactly with `:dag_id`; parity `rt-10-dag-code.json` masks only the editor surface, which FND-14 replaces, and skips the body text for the same reason) |
| RT-11 | `/dags/:dagId/details` | RT-05, FND-08 | S | **done** (2026-12-08; details table with the reference rows/testids and the copy label; JSON fields render a sized pretty-printed block with the two JSON cells masked until FND-17's JSON tree; the tall page's chrome text mirrors the reference's grayscale AA (the reference's composited scroll layer) while the header card/table keep subpixel AA; `harness/ui-parity` RT-11 route owned) |
| RT-12 | `/dags/:dagId/runs/:runId` + `details`, `asset_events`, `callbacks`, `events`, `code`, `required_actions` | FND-09, FND-06, FND-08, FND-14 | L | **done** (2026-12-10; `airflow-ui::pages::run`: detail shell + run header (state/run type/dates/duration/versions/conf + clear/mark/delete + note), Task Instances table on the default tab, Details table with duration stats, upstream asset events, deadline callbacks with per-callback logs, the run-scoped Events table and the Dag Code tab at the run's last version; `:param` ownership hands these seven shapes to Dioxus; o deep link `required_actions` renderiza a Task Instances com o HITL review modal de `pages::hitl` por cima e o fechar volta para `/dags/:dag_id/runs/:run_id`; `harness/ui-parity` RT-12 routes owned, with `rt-hitl-required-actions.json` adding the stable empty-modal variant and events/code entries; o chrome compartilhado é comparado sem máscara) |
| RT-13 | `/dags/:dagId/runs/:runId/tasks/:taskId` (shell/header) | FND-09, FND-08, FND-18 | M | **done** (2026-12-10; `airflow-ui::pages::task_instance`: header card (state + reason, operator, map index, try number, dates, duration, dag version, note preview), clear/mark-as actions, tab strip and the shared `DetailsLayout`; the non-mapped Audit Log, Code and Task Instances tabs reuse the shared `EventsTable`, `dag::CodeTab` and `TaskInstancesTable`; SSR + tests; parity gate `rt-13-ti-tabs.json`; owning only the non-mapped shapes keeps the ten mapped-instance tabs on the React fallback, follow-up) |
| RT-14 | `.../tasks/:taskId/logs` | RT-13, FND-13 | XL | **done** (2026-12-09; `airflow-ui::pages::task_instance`: the index/Logs tab over the FND-13 viewer, try selector, level/source filters synced to the URL, search/wrap/fullscreen/copy/download, pending-try polling, native log read in `airflow-api-core`; `harness/ui-parity` RT-14 owned; o nudge de 1 px do breadcrumb foi removido) |
| RT-15 | `.../tasks/:taskId/details` | RT-13, FND-08 | M | **done** (`airflow-ui::pages::task_instance`: try selector, extra links, blocking dependencies, main attribute table and additional attributes; native reads in `airflow-api-core` + `/ui/api/task_instance/*`; SSR + tests; parity harness `rt-15-task-instance-details.json` green) |
| RT-16 | `.../tasks/:taskId/xcom` | RT-13, FND-06, FND-07, FND-17 | L | **done** (2026-12-10; `airflow-ui::pages::task_instance`: the XCom tab with key/value/value-type columns, add/edit/delete dialogs and value preview; native reads/writes in `airflow-api-core::ui::task_instance`; `harness/ui-parity` RT-16 route owned) |
| RT-17 | `.../tasks/:taskId/task-state-store` | RT-13, FND-06, FND-17 | M | **done** (2026-12-10; `airflow-ui::pages::task_instance`: the task state store table with key/value/updated-at, add/edit/delete/clear-all and the HITL try selector; native reads/writes in `airflow-api-core::ui::task_instance` over `airflow-dags::task_state_store`; `harness/ui-parity` RT-17 route owned) |
| RT-18 | `.../rendered_templates`, `.../asset_events`, `.../required_actions` | RT-13, FND-16, FND-17 | M | **done** (2026-12-10; `airflow-ui::pages::task_instance`: rendered templates over the FND-14 viewer, asset events reusing the shared `AssetEventCard`, and the required-actions HITL form with response; `harness/ui-parity` RT-18 routes own all three tabs, masking only the rendered-template code surface that FND-14 replaces) |
| RT-19 | `/dags/:dagId/runs/:runId/tasks/:taskId/mapped` + `/mapped/:mapIndex` + `details` | FND-09, FND-06, FND-10 | M | **partial** (2026-12-16; `airflow-ui::pages::task_instance`: the aggregate `/mapped` list renders the mapped summary header (per-state counts, dates, duration) and the shared task-instance table, with the map-index crumb loading the task's indexes; every `/mapped/:mapIndex` tab — Logs, Required Actions, Rendered Templates, XCom, Task State Store, Asset Events, Events, Code, Details and Task Instances — mounts the same component as its non-mapped sibling with the map index passed through, and the task-instance plugin tab mounts `pages::plugin::PluginView` under both the normal and the mapped shell (the mapped tab strip is built in-page so its links keep the index); the aggregate `/mapped/details` tab renders the run summary and the task definition under the same shell; the mapped Required Actions visibility follows 3.4.1: index-scoped only when `region_id` and `region_index` are in the URL; an empty Required Actions page redirects like 3.4.1 and every tab link, plugin tabs included, keeps the region coordinates; the header, try detail and extra links read the row the URL coordinates name, and tries, logs and blocking dependencies follow the fetched instance's region; the archived-try view (`try_number` with both region coordinates) reads the try detail by region, swaps the header to the archived try and keeps only Logs, Details and Required Actions (redirecting other tabs to Logs), the detail breadcrumb's task-instance read and map-index options carry the region coordinates and prefer the current pass, and a loop pass in a dynamic region reports the public map index `-1` (no map-index stat or title bracket); dynamic regions without URL coordinates resolve through `TaskCoordinateResolver` in the UI server fns, and task instance/try responses report `in_loop` and `loop_iteration` (`{loop_id, iteration}`) for a loop pass; `harness/ui-parity` RT-19 routes own the mapped list, the aggregate and per-index mapped details and `rt-19-mapped-tabs.json` (including mapped logs and mapped required actions over the seeded mapped log/HITL fixture; o chrome compartilhado é comparado sem máscara e só a superfície de código FND-14 fica mascarada) |
| RT-20 | `/dags/:dagId/runs/:runId/tasks/group/:groupId` + `iterations` | FND-09, FND-06, FND-10 | M | **done** (`airflow-ui::pages::task_pages::group`: `DetailsLayout` + group header card (state, per-state counts, dates, duration), Clear / Mark as actions over the group rows, the shared task-instance table scoped to the run and group, and the `iterations` empty state; loop summary/outcome stats are stand-ins until the loop family lands; `harness/ui-parity` RT-20 routes owned without masks) |
| RT-21 | `/dags/:dagId/tasks/:taskId`, `/dags/:dagId/tasks/group/:groupId` | FND-09, FND-06, FND-08, FND-16 | M | **done** (2026-12-10; `airflow-ui::pages::task_pages`: task and group headers with docs, the full tab strip, and the `task_instances`, `required_actions` and `events` tabs over the shared tables — the task-instance list scoped by the Dag and exact task or `task_group_id`, the Dag-scoped HITL list (exact task on a task route; a group keeps the task column, like `HITLTaskInstances` ignoring `groupId`), and the audit log for a task; the Overview keeps its time range, failed-task trend and duration chart; HITL tab gated by a Dag-scoped count; loop history and needs-review card are stand-ins; `harness/ui-parity` RT-21 lists the two Overview routes (right panel masked, body text skipped for the Chart.js canvas) and the five tab routes without masks) |
| RT-22 | `/assets` (AssetsList) | FND-05, FND-06, FND-07, FND-08 | M | **done** (SSR + hydration; table, search+filters, sort/pagination, dependency/alias/watcher popovers, create event; `/assets` owned exactly, asset detail stays React; `harness/ui-parity` RT-22 owned) |
| RT-23 | `/assets/:assetId`, `/assets/:assetId/asset-state-store` | FND-02, FND-04, FND-06, FND-07, FND-11, FND-17 | XL | **done** (2026-12-08; SSR + hydration; breadcrumb/create-event row, split graph/panel layout, header card, events card list with the date-range/dag/task filters and presets, asset state store table with add/edit/delete/clear-all; native `/ui/dependencies` scheduling + data graphs in `airflow-api-core`; `harness/ui-parity` RT-23 lists both routes, graph panel included, with no mask; `:param` exact-segment ownership leaves the plugin route on React; stand-ins: graph download as SVG instead of PNG (ADR-111), Monaco value editor) |
| RT-24 | `/connections` | FND-05, FND-06, FND-07, FND-17 | L | **done** (SSR + hydration; table, search, add/edit/duplicate/delete, bulk delete, test; `hook_meta` via the metadata child; `harness/ui-parity` RT-24 owned) |
| RT-25 | `/variables` | FND-05, FND-06, FND-07, FND-17 | L | **done** (SSR + hydration; table/search/add/edit/delete/bulk delete/JSON import; `harness/ui-parity` RT-25 owned) |
| RT-26 | `/pools` | FND-05, FND-06, FND-07, FND-17 | M | **done** (SSR + hydration + JWT/refresh + CSRF; Docker `dx` build; `harness/ui-parity` RT-26 owned) |
| RT-27 | `/configs`, `/plugins`, `/providers`, `/jobs` | FND-05, FND-06, FND-07 | M | **done** (SSR + hydration; plugin/provider/config metadata via the metadata child; native jobs SQL; `harness/ui-parity` RT-27 routes owned) |
| RT-28 | `/dag_bundles`, `/dag_bundles/:bundleName` | FND-05, FND-06, FND-08 | M | **done** (SSR + hydration; native list/detail/file reads with the reference bundle visibility and import-error scoping; version/last-refreshed/import-error/active cells, header card, parsed-file table and import-error dialog; `harness/ui-parity` RT-28 routes owned) |
| RT-29 | `/deadlines`, `/events` | FND-05, FND-06, FND-07, FND-08 | M | **done** (SSR + hydration; native reads in `airflow-api-core`; `harness/ui-parity` RT-29 routes owned) |
| RT-30 | `/xcoms` (XCom global) | RT-16 | L | **done** (2026-12-10; `airflow-ui::pages::xcoms`: the reference columns, URL sorting/paging, the `XComFilters` set and the expand/collapse pair; native read `airflow-api-core::ui::xcoms` over the `~`/`~`/`~` `xcomEntries` route, scoped to the caller's readable Dags; the RT-16 value cell and dialogs moved to the shared unit; `harness/ui-parity` RT-30 owned) |
| RT-31 | `/required_actions` (HITL) | FND-05, FND-06, FND-07, FND-17 | M | **done** (SSR + hydration; tabela, busca e filtros, drawer de review com o formulário de resposta (opções/params, approve/reject), leituras nativas em `airflow-api-core` e escrita que grava a resposta e reagenda a task; `harness/ui-parity` RT-31 owned) |
| RT-32 | `/settings`, `/security/:page/*` | FND-02, FND-05 | M | **done** (SSR + hydration; browser-local preferences with the Chakra `sm` Select/Switch recipes and the reference segmented control; security iframe with the auth manager menus from the shell, the reference sandbox and the same-origin deep-link sync; `harness/ui-parity` RT-32 routes owned) |
| RT-33 | `/plugin/:page/*` em todas as shells | FND-18 | L | **done** (2026-12-17; topo `/plugin` e plugin tabs do Dag, do run, do asset, do task, do task group e do task-instance (normal e mapped) owned: `pages::plugin::PluginView` monta o `ExternalViewPage` — external view em iframe sandbox, React app pela ilha, `legacy-fab-views` e 404 — dentro do shell de cada família, com as URLs `.../plugin/:page/*` no manifesto e barra de progresso até o catálogo chegar; os dois subtrees de plugin do task-instance são prefixos, então o mapped também aceita path aninhado com `:map_index` numérico; `harness/ui-parity` RT-33 e `rt-33-plugin-more` owned, incluindo o path aninhado do mapped; o chrome compartilhado e o grafo do asset são comparados sem máscara) |
| RT-34 | `*` (Error) | FND-05 | S | **done** (catch-all inside `BaseLayout`; unknown children of owned prefixes only, unowned URLs stay on React; router error boundary renders the same page; `harness/ui-parity` RT-34 routes owned) |

### Ondas e lanes

- **Primeira página**: RT-26 (Pools) ponta a ponta — SSR, hydration, auth, CSRF, build, Docker e
  Playwright, sem BFF `/ui/*` nem Grid (ADR-123).
- **Wave 0** (fundação, nesta ordem de lanes): 0A FND-01/02/03/19 em paralelo; 0B FND-04/06/07/08/17;
  0B2 FND-05/18; 0C1 FND-10/11/12/13/14/15/16; 0C2 FND-09; 0D FND-20.
- **Wave 1** (sem detail shell), em paralelo com a Wave 0C de Grid/Graph: RT-02, RT-03 + RT-04 (um
  único PR), RT-22, RT-24, RT-25, RT-26, RT-27, RT-28, RT-29, RT-30, RT-31, RT-32, RT-34; RT-01
  quando charts e slot de plugin estiverem verdes.
- **Wave 2** (famílias de detalhe, depois de FND-09/10/11/12 verdes): RT-05 + RT-06 + RT-07 + RT-11,
  RT-08, RT-09, RT-10, RT-12, RT-13 + RT-15, RT-14, RT-16 + RT-17 + RT-18, RT-19 + RT-20 +
  RT-21, RT-23, RT-33.
- **Regra de conflito**: lane não edita arquivo compartilhado fora das linhas de registro da própria
  unit, nem `routes.rs`, `Cargo.toml`, JSON de locale, código gerado da API ou CSS global. Cada
  unit registra a si mesma no próprio módulo (`pages/<unit>/mod.rs` expõe `page`, `OWNED_PREFIXES`
  e `OWNED_ROUTES`) e entra em uma única lista alfabética em `pages/mod.rs`, um item por linha; as
  demais listas (`mod` de `data/`, `dto/`, `ui/`, operações e as rotas de paridade) são um item por
  linha, ordenadas, e as rotas de paridade ficam em `harness/ui-parity/routes/<unit>.json` (arquivo
  novo por unit). Precisa de primitive nova? PR pequeno no dono do kit. Cada lane usa
  `CARGO_TARGET_DIR=target/<lane>` (ou `sccache`) para não brigar pelo lock.
- **Merge**: um PR por pacote de rota, com os testes de paridade do pacote, squash-merge quando
  verde (ADR-114). O `MAP.md` é o estado: a unit muda para `done` só com a prova do gate.

### Perguntas abertas (UI)

1. **Alias `/ui`**: o harness compara os bytes de `/ui`; em modo `rust`, `/ui` vira redirect para
   `/` (com mudança de harness) ou continua servindo o shell React? (pesquisa
   `ui-plugins-and-ui-switch.md` §4.5).
2. **Query repetida**: como modelar `tags`, `teams`, `owners` e `advanced_search` no route enum do
   Dioxus (campo `RawQuery(String)`?) sem perder o contrato das 129 chaves — protótipo antes da
   Wave 1 (`ui-route-inventory.md` trap 4).
3. **Fixture de plugin**: o plugin de teste que exercita todos os tipos de extensão precisa ser
   escrito e versionado; o HITL Review entra como primeiro caso de paridade (ADR-110).
4. **Mermaid**: `merman` entrega o mesmo tipo de diagrama, não o mesmo desenho; falta definir o
   gate visual e o que fazer com diagramas não suportados (ADR-111).
5. **Graph**: falta fixar a fonte usada na medição de texto do ELK, o limite e a invalidação do
   cache de layout por versão da DAG, e o texto de atribuição EPL-2.0 no `NOTICE` quando
   `elk-layout` entrar.
6. **Licenças**: tokens/tema, 22 JSON de tradução e sprite de ícones vêm de código Apache-2.0 do
   upstream; só `elk-layout` foi decidido para o `NOTICE` — falta a política de atribuição dos
   demais (a pesquisa de route inventory chama isso de trap 25).
7. **Grid NDJSON**: manter `/ui/grid/ti_summaries` como rota axum crua em vez de server function
   para preservar o streaming; falta definir como ela convive com `/ui/api/` (ADR-116).
8. **Fixture mode**: falta o dataset fixo, o congelamento de relógio/locale no CI e o dono da
   baseline Playwright (ADR-122).
9. **Capability fallback**: grants por DAG não caem mais no React (ADR-117); a permissão é lida a
   cada server function, falta medir se vale cache por sessão.
10. **Browser floor e fontes**: overlays usam `position-anchor` (Baseline 2026); decidir fallback e
    se a UI empacota Inter para layout determinístico (`ui-visual-parity.md` §8).
11. **Dioxus 0.8**: falta o gatilho de migração e o pin de `dioxus-primitives` (hoje um commit da
    branch `v0.7`) (ADR-108, ADR-121).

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
nativos (ADR-005). A UI nova deixou de ser fora de escopo: é o plano da seção **UI Dioxus**.
