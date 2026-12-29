# Scheduler nativo: contrato, escopo e ordem (2026-11-20)

> Nota histórica: o que este texto adia ou deixa fora do v1 pode já estar implementado; veja [`../FUNCTIONAL_GAPS.md`](../FUNCTIONAL_GAPS.md) e [`../MAP.md`](../MAP.md).

Fonte primária: `reference/airflow` (3.4.0). Este documento fecha a pesquisa da onda 6 e alimenta
ADR-033. Nenhum código foi escrito ainda.

## O que o scheduler 3.4.0 faz (e o que ele não faz)

- **Não fala com o dag-processor.** O runner lê `serialized_dag.data`, `dag_version` e `dag` direto do
  banco (`jobs/scheduler_job_runner.py:3264-3452`, `models/dagbag.py:195-240`); o docstring em
  `scheduler_job_runner.py:1960` é resíduo.
- **Não existe `_purge_db`.** Limpeza é `airflow db clean` (CLI). O loop só tem
  `_purge_task_instances_without_heartbeats` (`SJR:4057`).
- **O cabinet de mídia é `_process_executor_events`** — no caminho feliz o worker já gravou o estado
  via `/execution/` e o passo não faz nada (`SJR:1690-1707`).
- **O scheduler emite JWT de workload** e é **produtor** do Redis/Celery (ADR-033).

## Loop mínimo para o corpus (run manual)

`POST /dagRuns` (já portado) cria `dag_run.state='queued'` e TIs com `state=NULL`. Para chegar a
`success`/`failed` com o worker Python **sem mudanças**:

| # | passo | ref | efeito observável |
|---|---|---|---|
| R1 | linha `job` (`SchedulerJob`, running, heartbeat) | `jobs/job.py:283-302,411-424` | `queued_by_job_id`, `jobs check`, `/health` 8974 |
| R2 | `_start_queued_dagruns` | `SJR:3163-3262` | `dag_run.state='running'`, `start_date` |
| R3 | `get_running_dag_runs_to_examine` → `update_state` → `_get_ready_tis` → `schedule_tis` | `DR:765-806,1279-1528,1720-1837,2659-2760` | TI `scheduled`, `try_number>=1`; run terminal |
| R4 | seção crítica: pool (`FOR UPDATE NOWAIT`) + advisory lock 2 + `_select_task_instances_to_queue` + `_mark_task_instances_queued` | `SJR:690-1233` | TI `queued`, `queued_by_job_id`, `external_executor_id` |
| R5/R6 | publicar `execute_workload` e `executor.heartbeat()` | `CE:181-270,453-461` | worker consome |
| R7 | `_process_executor_events` | `SJR:1471-1837` | falha externa/adoção; no caminho feliz é no-op |

Poll do result backend (`celery_taskmeta`) entra junto com R7, não antes.

### Pode ficar de fora no primeiro scheduler (com diff nomeado)

criação de runs agendados; paused/draining; backfills; deadlines; HITL; métricas statsd; assets;
limpeza de triggers/bundles; `adopt_or_reset_orphaned_tasks` (só antes de teste de restart).

### Contrato do executor (o que o worker lê)

Mensagem Celery `execute_workload`, um argumento: `ExecuteTask` serializado
(`executors/workloads/task.py:34-146`):

- `ti`: `id, task_id, dag_id, run_id, try_number, dag_version_id, map_index, hostname,
  context_carrier, queue, pool_slots, priority_weight` — `external_executor_id`/`executor_config`
  ficam de fora;
- `dag_rel_path`, `token`, `log_path`, `bundle_info{name,version,version_data}`,
  `sentry_integration`, `type="ExecuteTask"`;
- `queue = ti.queue`, `task_id = ti.external_executor_id`;
- token HS512, claims `sub=ti.id`, `scope="workload"`, `aud="urn:airflow.apache.org:task"`,
  `kid="not-used"`, `exp = agora + [scheduler] task_queued_timeout` (600 s).

Envelope kombu v2: `{body: base64(JSON([[args], {}, {callbacks,errbacks,chain,chord}])),
content-encoding, content-type, headers{task:"execute_workload", id, root_id, argsrepr, origin,
retries:0, timelimit:[null,null], ...}, properties{correlation_id, reply_to, delivery_mode:2,
delivery_info{exchange:"",routing_key:queue}, priority:0, body_encoding:"base64", delivery_tag}}`.
Amostra real: `harness/executor/reference-frame.json`.

O worker grava o estado via `/execution/`; em retry, a **API** arquiva a tentativa e cria a sucessora
(`TI:1773-1812`).

## Ordem de port (cada unidade = crate + gate)

| unidade | escopo | gate |
|---|---|---|
| U0 | ADR-033 (feito) | — |
| U1 | `crates/airflow-executor`: DTO + token + publish + poll | frame igual ao fixture (campos aleatórios normalizados); worker consome a mensagem |
| U2 | `dagview`: `serialized_dag.data` → `DagFacts` | projeção igual à do `SerializedDAG` para as 121 DAGs |
| U3 | `crates/airflow-timetable`: cron/delta/none → `next_run_info` | casos puros, `now` como parâmetro, DST |
| U4 | `crates/airflow-readiness`: as cinco `ti_deps` | matriz (grafo × estados upstream) gravada do original |
| U5 | `crates/airflow-scheduler` escopo A: run manual ponta a ponta | canário + dump |
| U6 | criação de runs agendados | seed com `next_dagrun_create_after` no passado, dump |
| U7 | pools/queues/concorrência/lock | 2 schedulers concorrentes, pools pequenos |
| U8 | retries/recuperação | injeção de falha (worker/scheduler mortos) |
| U9 | higiene (paused/draining/timeouts/GC) | um caso por tarefa |
| U10 | empacotamento (`docker-compose.yaml`, `airflow scheduler`, `/health`) | compose + healthcheck |

## Prova

- **Unidades puras (U2–U4):** `record`/`diff`/`gate` com casos JSON, sem relógio.
- **Wire (U1):** captura do frame no Redis (`MONITOR`), normalizando `delivery_tag`, ids e
  `jti/iat/nbf/exp`; depois worker real consome o frame do port.
- **Processo (U5–U9):** daemon one-shot (`--num-runs`, `--only-idle`) + dump do banco; o canário
  cobre o caminho manual.

## Não simplificar

advisory lock 2 + `slot_pool FOR UPDATE NOWAIT`; `FOR UPDATE SKIP LOCKED`; relógio do banco para
`run_after`/`next_dagrun_create_after`; `last_scheduling_decision` antes da checagem de deps;
`open = total - running - queued [- deferred]`; `max_active_runs/tasks`; rotação de `try_number` com
arquivamento (`working_set`, `archived_reason`); `retry_at` com jitter sha1 determinístico;
`depends_on_past`/`wait_for_downstream`; matriz completa de trigger rules; `fail_fast`;
`external_executor_id` = `task_id` do Celery; fast-path de `EmptyOperator`.

## Fora do v1 (recusar alto se o bundle precisar)

assets (inclusive asset-gated), backfills, partições, deadlines, HITL, multi-team, loops/regiões,
expansão de mapped tasks, métricas, `db clean`.
