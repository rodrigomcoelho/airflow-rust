# GLOSSARY — termos do Airflow 3.4.0 e seus nomes no Rust

Um termo do original, o que significa, e o nome que o port usa (tipo, módulo, função) ou `(sem
equivalente)` quando o termo fica só como vocabulário. Cada unit nova acrescenta aqui antes de
escrever código.

| Termo (original) | Significado | Nome no Rust |
|---|---|---|
| Dag | grafo de tarefas; arquivo Python autorado com `from airflow.sdk import DAG` | `Dag` |
| DAG id | identificador textual único (`dag_id`) | `DagId` (string newtype) |
| DagBundle | origem dos arquivos de DAG; na v1 `LocalDagBundle` sobre um diretório | `DagBundle`, `LocalBundle` |
| DagModel / `dag` | linha da tabela `dag`: ids, pausa, bundle, política de parsing | `DagRow` |
| DagVersion / `dag_version` | snapshot serializado de uma versão do DAG | `DagVersion` |
| serialized_dag | JSON do DAG com estrutura de tasks (sem código do usuário) | `SerializedDag` |
| DagBag | coleção carregada de DAGs (no dag-processor) | `DagBag` (só no lado CPython) |
| DagRun / `dag_run` | execução de um DAG com `run_id`, tipo (`manual`, `scheduled`, …), estado | `DagRun`, `RunId` |
| TaskInstance / TI | execução de uma task num DagRun, com `try_number` e `map_index` | `TaskInstance`, `TiKey` |
| TaskInstanceState | `none/queued/running/success/failed/upstream_failed/skipped/…` | `TaskState` |
| Task SDK | `airflow.sdk`: contrato de autoria e runtime de task | `sdk` (pacote Python embutido) |
| Execution API | HTTP em `/execution/`, worker↔api-server, JWT por task instance | `execution_api` |
| Workload | unidade enviada ao executor e executada pelo worker | `Workload` |
| Executor | componente que enfileira workloads (`CeleryExecutor`) | `Executor` |
| Celery / kombu | fila do compose; app `airflow.providers.celery.executors.celery_executor.app`, fila `default` | `Broker` (cliente do protocolo) |
| Coordinator | ponte nativa worker↔runtime de outra linguagem (`[sdk] coordinators`, 3.4.0) | (fora da v1, ADR-005) |
| Scheduler | laço que casa DAGs com o tempo e cria DagRuns/TIs | `scheduler` |
| Dag Processor | processo que importa arquivos de DAG e grava `serialized_dag` | `dag_processor` |
| Triggerer | processo que roda triggers assíncronos (deferrable) | `triggerer` |
| Job / `job` | linha de daemon vivo com `latest_heartbeat`; lida por `airflow jobs check` | `JobRow`, `JobType` |
| Timetable | regra de agendamento (`CronDataIntervalTimetable`, etc.) | `Timetable`, `CronTimetable` |
| Catchup | criação retroativa de runs entre `start_date` e agora | `catchup` |
| Backfill | execução em massa de intervalos históricos (fora da v1) | `backfill` |
| Pool / `slot_pool` | limite de paralelismo nomeado | `Pool` |
| Queue | nome de fila do executor; roteia tasks a workers | `QueueName` |
| XCom | valor trocado entre tasks; tabelas `xcom_v1`/`xcom_v2` | `Xcom` |
| Variable / Connection | configuração persistida; criptografada com Fernet | `Variable`, `Connection` |
| Fernet | AES-CBC + HMAC-SHA256 sobre base64; chave `FERNET_KEY` | `Fernet` |
| Asset | dado produzido/consumido que agenda DAGs (fora da v1) | `Asset` |
| HITL | Human-in-the-loop, aprovação humana de task (fora da v1) | `hitl` |
| FAB | Flask-AppBuilder: auth manager, tabelas `ab_*`, login de sessão | `fab` (compat de schema e rotas) |
| API v2 | REST em `/api/v2`, OpenAPI `info.version = "2"` (94 paths, 134 ops) | `api_v2` |
| UI | React servida em `/ui` a partir de `airflow/ui/dist` | `ui` (assets do 3.4.0) |
| `airflow.cfg` | arquivo de config; precedência sobre defaults, `AIRFLOW__*` sobre ele | `Config` |
| `AIRFLOW__SECAO__CHAVE` | override de config por env | `Config::env_override` |
| Log de task | arquivos por `dag_id/task_id/run/try` lidos pela API | `TaskLogStore` |
| Heartbeat | sinal de vida gravado em `job.latest_heartbeat` | `heartbeat` |
| `airflow-init` | serviço one-shot: migra, cria admin, chama `config list` | (passos da CLI) |
| Front door dispatcher | camada do api-server que decide por request entre Dioxus, React (fallback) e as rotas axum nativas, antes do SSR e respeitando os prefixos reservados (`/api`, `/auth`, `/execution`, `/pluginsv2`, `/static`, `/ui`) | `ui_dispatcher` |
| BFF | endpoints `/ui/*` que a UI React consome e que devolvem linhas enriquecidas (latest runs, contadores, props de plugin) que `/api/v2` não tem | `airflow-api-core` |
| React island | runtime React 19 + Chakra 3 carregado sob demanda para `react_apps` inline e actions React de plugin; o único JS permanente da UI Rust | `airflow-ui-plugins` |
| Route family | shell mais todas as tabs navegáveis de uma entidade (Dag, Run, Task Instance, Task, Asset); é a unidade de migração e de gate | família de rotas (RT-xx) |
| Fallback rate | fração de requests de UI entregues ao React por rota não portada ou por capability não suportada (grants por DAG, `base_url` não-root, multi-team) | `fallback_rate` |
| Fixture mode | modo do api-server que serve um dataset fixo e determinístico (relógio e locale congelados) para o gate Playwright e o diff visual | `--ui-fixtures` |
| Capability fallback | decisão do dispatcher de servir o React quando a configuração ou a permissão do usuário ainda não é suportada nativamente | `ui_dispatcher` |
