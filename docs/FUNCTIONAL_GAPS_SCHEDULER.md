# Scheduler nativo: inventário funcional (SC1, 2026-12-22)

Fonte primária: Apache Airflow 3.4.1 (`models/dagrun.py`, `jobs/scheduler_job_runner.py`,
`ti_deps/deps/`). O scheduler Rust vive em `crates/airflow-scheduler` (`port.rs` = loop e seção
crítica; `schedule.rs` = decisão por run; `state.rs` = fatos do Dag e matriz pura; `dag_cache.rs` =
cache limitado de fatos).

Legenda: **portado** = comportamento do 3.4.1 implementado com gate; **parcial** = caminho comum
implementado, borda documentada; **fallback** = o Rust mantém o comportamento antigo e avisa;
**fora do v1** = não faz parte do escopo do scheduler nativo.

## Inventário

| item | referência | status | gate |
|---|---|---|---|
| linha `job`, heartbeat, `complete_execution` | `jobs/job.py:283-302,411-424` | portado | canário, `harness/scheduler/run.sh` |
| criação de runs agendados + `calculate_dagrun_date_fields` | `SJR:3264-3452` | portado | `harness/scheduler/scheduled-run.sh` |
| `_start_queued_dagruns` (max_active_runs por Dag/backfill) | `SJR:3179-3273` | portado | `harness/scheduler/run.sh` |
| `dagrun_timeout` | `SJR:3330-3360` | portado (SC1) | `harness/scheduler/core-state.sh` |
| `get_running_dag_runs_to_examine` (limite da config, `run_after`, paused/stale) | `DR:795-838` | portado (SC1) | `airflow-scheduler` unit |
| lock por `dag_run` (`FOR UPDATE SKIP LOCKED`) + escritas com checagem de estado | `SJR:3300-3400` | portado (SC1) | unit, teste de banco (`AIRFLOW_SCHEDULER_DSN`: duas linhas mapped, só a lida muda) |
| `update_state`: leaves efetivas (teardown/`on_failure_fail_dagrun`/removed) | `DR:1231-1262,1310-1500` | portado (SC1) | `state.rs` unit |
| deadlock (`all_tasks_deadlocked`) | `DR:1425-1480` | portado (SC1) | `state.rs` unit |
| `task_instance_scheduling_decisions` / `_get_ready_tis` | `DR:1506-1544,1745-1865` | parcial (SC1) | `core-state.sh` |
| identidade por `(task_id, region_index)` (map index) | `TI` PK | portado (SC1) | teste de banco (`AIRFLOW_SCHEDULER_DSN`) |
| TIs `removed` quando a task sai do Dag | `DR:1506-1530` | portado (SC1) | sem gate próprio |
| `PrevDagrunDep` (depends_on_past / wait_for_downstream) em ≤1 query por run | `prev_dagrun_dep.py` | portado (SC1) | `core-state.sh` (3 runs), unit |
| setup constraint + teardown scope | `trigger_rule_dep.py:700-780` | portado (SC1) | `state.rs` unit (setup); teardown scope em `core-state.sh` |
| `NotPreviouslySkippedDep` (XComs `skipmixin_key`, ≤1 query por run) | `not_previously_skipped_dep.py` | portado (SC1) | `state.rs` unit |
| `ReadyToRescheduleDep` | `ready_to_reschedule.py` | portado | `harness/scheduler/reschedule.sh` |
| `retry_at` persistido | `DR:1782-1791` | portado | canário |
| `schedule_tis`: escrita por id com CAS de estado (uma query por TI, sem chunk) | `DR:2687-2800` | portado (SC1) | teste de banco (`AIRFLOW_SCHEDULER_DSN`) |
| fast-path de `EmptyOperator` (success direto, sem worker) | `DR:2796-2810` | portado (SC1) | unit + harness |
| `start_from_trigger` | `DR:2719-2760`, `TI:2688` | fallback com aviso: a task fica queued para o worker | sem gate próprio (aviso em `dag_warning`) |
| `fail_fast` / `max_consecutive_failed_dag_runs` | `DR:1440-1470` | pendente (PR3); `fail_fast` grava aviso até lá | `core-state.sh` (aviso) |
| `_are_premature_tis` | `DR:1867-1884` | portado no caminho comum: retry, reschedule e estados vivos contam como runnable | `core-state.sh` |
| `expansion` de mapped tasks / regions / loops | `DR:1755-1850` | fora do v1 (ADR-031/032) | recusa documentada |
| callbacks de Dag e de task | `DR:1607-1650`, `SJR:4120-4170` | portado | `harness/scheduler/callbacks.sh`, `task-callbacks.sh` |
| adoção/reset órfão, stuck queued, trigger timeout, HITL sweep, draining | `SJR:3465-3990` | portado | `drain.sh`, `heartbeat.sh`, `reschedule.sh` |
| pool + `core.parallelism` + `max_active_tasks` + advisory lock 2 | `SJR:690-1233` | portado | `harness/scheduler/run.sh` |
| `_set_exceeds_max_active_runs` no timeout/limite | `SJR:3345-3350` | fora do v1 | diff nomeado |
| métricas statsd (`dagrun.*`, `scheduler.*`) | `SJR:1955-2015` | fora do v1 | diff nomeado |
| backfill, assets, partições, deadlines, HITL, multi-team | vários | parcial/fora do v1 | docs/MAP.md |

## Cache de Dag (ADR-033)

`dag_cache.rs` guarda só os fatos já parseados (`DagFacts`: ordem, arestas, flags por task,
leaves, escopos de setup/teardown) - nunca o documento `serialized_dag` inteiro. Limite de
entradas (LRU, `RUST_SCHEDULER_DAG_CACHE_SIZE`, default 128) e reconciliação por
`(dag_version_id, dag_hash)`: uma reescrita in-place do mesmo `dag_version_id` (quando nenhuma TI está
pinada nele) ou um Dag que sumiu → a entrada cai e é reparseada no próximo uso.
Com 1000 Dags e o limite de 128, o processo mantém 128 conjuntos de fatos; o teste
`the_cache_stays_bounded_with_1000_dags` imprime a RSS medida do processo (`ps`) como evidência
(não é um limite assertado).

## Warnings

O scheduler Rust grava um aviso durável quando roda uma feature sem suporte:

- `warning_type = 'scheduler unsupported feature'` em `dag_warning`;
- a mensagem começa com `Rust scheduler:` e aponta
  `docs/FUNCTIONAL_GAPS_SCHEDULER.md#<feature>`.

O dag-processor reconcilia só os quatro tipos que ele mesmo produz
(`airflow-dagproc/src/store.rs::WARNING_TYPES`), então um reparse do Dag não apaga o aviso (teste de
banco em `airflow-dagproc`, `AIRFLOW_DAGPROC_DSN`). O `core-state.sh` confere que o aviso é gravado.
O dag-processor de referência (Python) apaga no reparse os tipos de aviso que não produz, então a
sobrevivência vale para o dag-processor nativo, não para o stack de referência.

### Voltar ao scheduler de referência

Nada do estado normal do scheduler depende do aviso; mas para deixar o banco como o scheduler de
referência espera, apague os avisos do Rust antes de subir o daemon original:

```sql
delete from dag_warning where warning_type = 'scheduler unsupported feature';
```

Se houver um run preso em `start_from_trigger` no meio do caminho, os TIs ficam `scheduled`/`queued`
como o scheduler de referência também deixaria; nenhuma tabela extra é usada.
