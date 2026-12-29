# dag-processor nativo: fronteira, ordem e provas (2026-11-20)

> Nota histórica: o que este texto adia ou deixa fora do v1 pode já estar implementado; veja [`../FUNCTIONAL_GAPS.md`](../FUNCTIONAL_GAPS.md) e [`../MAP.md`](../MAP.md).

Fontes: `reference/airflow` 3.4.0, o seed (`crates/airflow-db/seed.sql`) e o port atual. Fecha a pesquisa da
onda 5.

## Números que mandam

- 122 DAGs em **71 arquivos** e **4 bundles**; todos `version_number=1`, `data_compressed` NULL,
  `dag_code` por versão.
- Parse custa **0,04–0,15 s/arquivo**; `import airflow` + `airflow.sdk` custa **~1,42 s**. Exec por
  parse não fecha o intervalo de 30 s → precisa de interpretador quente.
- 10 tipos de timetable, incluindo **1 plugin do usuário**; `next_dagrun*` só existe em 34/122.

## Fluxo (o que escreve o quê)

`airflow dag-processor` → `job` (`DagProcessorJob`, heartbeat 5 s) → `sync_bundles_to_db`
(`dag_bundle`) → loop (queue por mtime, `min_file_process_interval` 30 s, `parsing_processes=2`) →
filho forkado (`DagFileParseRequest` por socket) → `BundleDagBag.collect_dags` (importa o arquivo,
roda policies, serializa `DagSerialization.to_dict`) → resultado por socket →
`update_dag_parsing_results_in_db` (uma transação por arquivo):
`dag` (colunas de `collection.py:766-848`, incl. `next_dagrun*`), `serialized_dag` (hash md5 do JSON
canônico; 3 ramos de versionamento), `dag_version` (`FOR UPDATE NOWAIT`, `version_number+1`),
`dag_code` (md5), `import_error` (upsert por bundle/filename), `dag_warning`, `dag_tag`.
Stale: arquivo sumiu → `is_stale=true`; tempo (`stale_dag_threshold` 50 s) → idem.

## Fronteira

- **Irredutivelmente Python**: import do DAG (código do usuário, policies, plugins), a serialização
  (`to_dict`), e o timetable para `next_dagrun*` (há 1 plugin no corpus).
- **Recomendação**: um **pooler Python quente por slot de parse**, que importa `airflow` uma vez e
  faz `fork()` por arquivo; Rust manda `{file, bundle_path, bundle_name}`, recebe o resultado e o
  `next_run` (com `reference_runs` buscados por Rust). Nada de PyO3 (fork de host tokio) nem exec
  por parse (1,4 s de import).
- **Rust**: bundles/config, descoberta (`.airflowignore`, `.pyc`, safe mode), fila/intervalos,
  supervisão/timeouts/log, hash canônico, versionamento, `dag_code`, erros/warnings/stale, job row,
  métricas, `airflow dag-processor`.

## Ordem

| # | unidade | prova |
|---|---|---|
| U1 | `crates/airflow-dagrow`: projeção pura `data`+fatos → colunas de `dag` | 122/122 iguais ao seed (34 com `next_dagrun*`) |
| U2 | `dagstore`: hash + `min_serialized_dag_update_interval` + 3 ramos de versão + `dag_code` + erros/warnings | replay de payloads num DB scratch; segunda execução não escreve nada |
| U3 | `crates/airflow-bundle`: config, sync/deactivate, descoberta, stale por arquivo, órfãos | 4 bundles, 71 arquivos; delete/rename |
| U4 | shim Python (`dagproc-child`): pooler + fork + parse + `next_run` | `serialized_dag.data` byte a byte para 122 DAGs + 5 casos de erro |
| U5 | daemon: loop, fila, timeout kill, stale, job/heartbeat, log, `--num-runs` | dump de 9 tabelas vs referência; scheduler/canário verdes |
| U6 | callbacks + priority parse | 1 callback; 1 priority request |

## Não simplificar

versionamento (in-place só sem TI pinned), `min_serialized_dag_update_interval`, stale (arquivo e
tempo), import errors (upsert + clear + `has_import_errors`/`is_stale`), warnings (set-diff, dup id,
purge), deadline UUID reuse, `dag_code` por versão, `next_dagrun*` (reference_run,
`exceeds_max_non_backfill`), polling com os três intervalos, isolamento por fork + timeout kill +
layout de log.

## Adiado (diff nomeado)

assets/asset refs, callbacks, priority parsing, stale bundle cleanup, version inflation checker,
multi-team, coordinators/lang-SDK, zip/YAML importers, statsd, `-D`/hot reload, `.pyc`/zip code.

## Riscos

1. **O dag-processor Rust não roda como binário no host**: o filho precisa do interpretador,
   site-packages e `/opt/airflow/dags` da imagem. V1 exige o binário dentro da imagem (mount/build
   linux), diferente das ondas 3–7b.
2. Versão do Python/instalação muda `fileloc`/`client_defaults` e **todos os hashes**.
3. mtime do bind mount (macOS) muda a cadência de reparse, não o conteúdo.
4. `parsing_processes=2` + `dag_version nowait` exigem o loop de retry, não upsert simples.
5. O binário Rust precisa inserir o job row/heartbeat antes do healthcheck de 30 s.
