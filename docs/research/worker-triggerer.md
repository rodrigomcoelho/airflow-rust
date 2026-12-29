# Worker Celery e triggerer nativos: fronteira, ordem e provas (2026-11-20)

> Nota histórica: o que este texto adia ou deixa fora do v1 pode já estar implementado; veja [`../FUNCTIONAL_GAPS.md`](../FUNCTIONAL_GAPS.md) e [`../MAP.md`](../MAP.md).

Fontes: `reference/airflow` 3.4.0 e o estado atual do port (`crates/airflow-execution`, `crates/airflow-executor`,
`crates/airflow-scheduler`). Este documento fecha a pesquisa da onda 7 (worker/triggerer).

## Worker

### Fluxo

`execute_workload` (kombu v2: `[[workload_json], {}, {callbacks…}]`) → `ExecuteTask`
(`executors/workloads/task.py:68-74`) → `BaseExecutor.run_workload` → **supervisor** por task
(`task-sdk/.../execution_time/supervisor.py`) → `PATCH /execution/.../run` (antes de entregar o
`StartupDetails`) → filho (fork/`posix_spawn`, 4 socketpairs length-prefixed) → `task_runner`
importa o DAG do bundle, renderiza, executa, manda `SucceedTask`/`RetryTask`/`DeferTask` → o
supervisor faz **um** `PATCH /state`, o heartbeat e o upload de log.

- `external_executor_id` **é** o task id do Celery (`celery_executor_utils.py:459-461`).
- `celery_taskmeta` (result backend `db+postgresql`) é escrito pelo worker; o resto do estado da TI
  só via `/execution` (`core/executors/base_executor.py:900-915`).
- Log: `log_path` vem no payload, renderizado pelo produtor; o filho escreve no fd 3 e o supervisor
  no arquivo. `serve_logs` (8793) não é necessário neste compose (volume compartilhado).

### Fronteira

**Não** embutir CPython no processo Rust: o contrato do supervisor é de processo (fork/spawn, process
group, `SCM_RIGHTS`, `prctl`, signals). A forma recomendada:

- Rust: consome o Celery, valida o DTO, controla slots/prefetch/fair, spawn/kill/signal, pid file,
  pidbox/healthcheck.
- Python: **um bridge por slot** (processo longo) que lê uma workload, chama
  `BaseExecutor.run_workload` e devolve o exit code. De `supervise_task` para baixo é o 3.4.0
  verbatim. O 3.4.0 já assume supervisor reutilizado (`coordinator.py:148-150`).
- ADR-004 deve ser lido como "CPython na árvore de processos do worker", não PyO3 in-process.

### Ordem

| # | unidade | prova |
|---|---|---|
| W1 | consumir/decodificar/ack (kombu v2 → `ExecuteTask`) | frame do fixture decodificado; publicar do `crates/airflow-executor` e consumir com o worker Rust |
| W2 | bridge (1 processo Python por task), SIGTERM/SIGINT, pid file | canário completo com o worker Rust |
| W3 | pool de bridges, fair/prefetch 1, escalada de sinal, `TaskAlreadyRunningError`→`Ignore` | canário + latência p50/p95 + SIGKILL de bridge sem pendurar a TI |
| W4 | pidbox (`celery inspect ping`), `revoke`, argv do `airflow celery worker` | healthcheck do compose + `airflow celery list-workers` |
| W5 | triggerer: job row, heartbeat, `assign_unassigned`/`clean_unused`, pump; runner Python | canário deferrable + `jobs check` + dump de `job`/`trigger` |
| W6 | (adiado) `submit_event`/assignment sem supervisor Python | precisa golden do `next_kwargs.event` e de retry/no-retry |

### Não simplificar

`task_acks_late`, prefetch 1, `-O fair`; `external_executor_id` = task id; `/run` antes do startup e
adoção do `Refreshed-API-Token`; heartbeat e kill em 404/409/410; **um** `/state` terminal (409
descarta); `xcom_keys_to_clear` apagado no processo da task; process group, non-dumpable, ORM
bloqueado no filho; `TaskAlreadyRunningError → Ignore`.

### Adiado (diff nomeado)

`serve_logs` HTTP (volume compartilhado); `unacked`/visibility do kombu (mensagem perdida se o
consumidor morrer); `celery_taskmeta` (o scheduler nativo não faz poll); `ExecuteCallback`/
`TestConnection`; autoscale/gevent/flower/multi-team; runner nativo do triggerer; shared streams.

## Triggerer

- `trigger` table: `classpath`, `kwargs` (=`encrypted_kwargs`), `queue`, `triggerer_id`,
  `created_date`; aceita JSON plano quando começa com `{` (`models/trigger.py:169-186`) — o
  `/state` nativo já grava assim.
- Supervisor no processo principal (DB) + runner forkado com `asyncio`; loop: `assign_unassigned`
  (callbacks → prioridade → watchers, 50/pass, capacity 1000), pump, `submit_event`,
  `submit_failure`, `clean_unused` (limpa `trigger_id` de TIs não-deferred antes de deletar),
  heartbeat (suprimido se o runner está mudo >30 s), métricas.
- **Retomada é DB-direto**: `next_kwargs += event`, `trigger_id=NULL`, `state=scheduled`; o worker
  depois dá `/run` e recebe `next_method`. O triggerer **não** chama `/state`.
- V1 nativo: job lifecycle + assignment + pump; runner Python. `submit_event` nativo é W6.

## Riscos

1. Ler ADR-004 como PyO3 in-process transforma o worker num rewrite do `supervisor.py`.
2. Consumo Celery não está provado: pidbox é o healthcheck do compose; `unacked`/visibility e fair
   scheduling são as incógnitas.
3. Volume de logs compartilhado: qualquer drift no `log_path` quebra a UI e o canário.
4. Timeouts de trigger são reativos (só no cancelamento), não proativos — não "consertar".
