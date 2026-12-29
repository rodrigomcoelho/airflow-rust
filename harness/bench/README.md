# Scale benchmark

Local-only benchmark comparing Apache Airflow 3.4.1 (`compose.reference.yaml`) with the Rust stack
built from this checkout (`docker-compose.yaml` + `Dockerfile`). It is not part of CI.

```bash
bash harness/bench/run.sh --build-only  # build rust-airflow:bench once (outside the stack lock)
bash harness/bench/run.sh --dags 120    # default N=120 (143 DAGs); reuses the image tag
bash harness/bench/run.sh --dags 1000   # larger run; reference cold parse can take minutes
bash harness/bench/run.sh --rebuild     # force an image rebuild before measuring

# Large-N measurement without the batch-bound change phase, one stack per lock hold:
bash harness/bench/run.sh --dags 1000 --skip-change --stack reference
bash harness/bench/run.sh --dags 1000 --skip-change --stack rust
python3 harness/bench/bench.py --combine harness/bench/results/*-n1000-*.json
```

The image build is a separate step from measurement: it is skipped when `rust-airflow:bench`
already exists, and `--rebuild` forces it. Do not hold the stack lock while building; run only the
measurement phases under the machine's stack lock (and re-acquire between the two stacks/runs if
other workers need a turn). Measurement publishes the api-server on host port 18080 and runs the
two stacks sequentially in isolated compose projects (`airflow-bench-original`,
`airflow-bench-rust`) with their own volumes.

## Dag mix

N files, deterministic: one `bench_loop.py` generating `max(4, N // 5)` DAGs in a loop, four
slow-import files (`time.sleep(2)` at module top level), about 25% TaskGroup + mapped-task files,
one wide no-op DAG (`bench_wide`, `--wide-tasks` default 24 parallel `BashOperator` tasks), and
the rest simple static DAGs. Default N=120 is 1 loop file (24 DAGs), 4 slow files, 28
TaskGroup/mapped files, 1 wide file and 86 simple files: 143 DAGs total.

## Metrics

Both stacks use the same generated DAGs, Postgres 16, Redis 7.2, and the same benchmark environment
in `compose.bench.yaml`: `LOAD_EXAMPLES=false`, `dag_processor.refresh_interval=2`,
`bundle_refresh_check_interval=2`, `min_serialized_dag_update_interval=0`,
`dag_file_processor_timeout=1800`; the default `min_file_process_interval=30` is kept on both
stacks. The timeout is raised on both stacks because of a real Rust dag-processor bug: Airflow
applies `dag_file_processor_timeout` per file, while the Rust manager applies it to one batch child
covering all files, so with the default 50s the Rust stack kills its 120-file parse batch with:

```
airflow-dagproc: parse child: ["--manifest", "/tmp/airflow-dagproc/parse-manifest.json", "--out-dir", "/tmp/airflow-dagproc/parse"] killed after 50s
```

and never converges. The benchmark applies `dag_file_processor_timeout=1800` identically to both
stacks so the comparison can still run; the default-timeout failure is reported, not hidden.

1. **Cold parse**: fresh metadata database; timer starts when the API/scheduler/dag-processor/
   worker/triggerer start and stops when every expected `dag_id` exists in `serialized_dag` joined
   to `dag_version`. If it does not converge within `--cold-timeout` (default 900s), the run records
   `timed_out: true` instead of hiding it.
2. **Change latency** (skipped with `--skip-change`; at N=1000 a single full-batch reparse
   makes each edit/add wait minutes on both stacks, so the large run reports it as skipped):
   `--edit-repeats` (default 10) in-place edits of one simple file, each timed
   until a newer `dag_version` is visible (p50/p95). Airflow 3.4.1 updates an unpinned
   `dag_version` in place when the hash changes, so a no-op run pins the observed version before
   the next edit (the pin run is outside the timed interval). Adding a new file is timed until
   its `dag_version` exists; deleting it until `dag.is_stale = true`. Per-operation timeout
   `--change-timeout` (default 240s).
   Known finding: the reference bypasses `min_file_process_interval` for a modified file via its
   mtime check, while the Rust dag-processor reparses due files on the interval, so the Rust edit
   p50/p95 is gated by that 30s setting. The benchmark keeps the setting identical on both stacks
   and reports the gap rather than tuning it away.
3. **Steady resources**: waits for a quiet dag-processor window (CPU under 2% for three samples, up
   to 45s), then samples `docker stats --no-stream` 10 times at 1s: dag-processor CPU/RSS and the
   RSS of every running service. A background sampler runs for the whole stack run to report peak
   RSS for dag-processor and scheduler (and every service) in `resources.peak_rss_mib`.
4. **Scheduling throughput**: unpauses `bench_wide`, triggers `--runs` (default 10) manual runs via
   the API, and samples DB task-instance states plus the Redis `default` Celery queue length every
   0.5s until every run/task is terminal (`--run-timeout`, default 300s). Reports success rates,
   tasks/s, drain time, peak queues and the full sample series in JSON.

## Load mode

Off unless one of these is given. It runs after the metrics above, on the same stack.

```bash
bash harness/bench/run.sh --dags 10 --skip-change --active-dags 100 --history 100
bash harness/bench/run.sh --dags 10 --skip-change --active-dags 1000 --history 1000
bash harness/bench/run.sh --dags 10 --skip-change --backlog 5000 --mapped 5000
RUST_SCHEDULER_DAG_CACHE_SIZE=2000 bash harness/bench/run.sh --dags 10 --skip-change --active-dags 1000 --stack rust
```

The load Dags are part of the cold parse, so compare cold-parse times only between runs with the
same flags. In every phase the runs are created while the Dags are paused, then unpaused together.

- `--active-dags K`: K Dags (10 per file), each one run of a chain of 5 no-op tasks. Tasks/s, drain
  time, and p50/p95 from the upstream `end_date` to the downstream `scheduled_dttm`.
- `--backlog Q`: Q queued runs of a one-task Dag with `max_active_runs=16`.
- `--mapped M`: one run with M mapped instances. `MAX_MAP_LENGTH=10000` is set on both stacks.
- `--history R` (needs `--active-dags`): R finished runs per active Dag, cloned in SQL from a real
  successful run, then `ANALYZE`.
- With `--active-dags`, a 30 s idle window follows, then p50/p95 of 50 sequential calls each to the
  Dag list, home page, grid and dashboard. The reference is called on the React UI routes and the
  Rust stack on the routes of its own UI, so compare the response bytes too.

Each phase records `pg_stat_statements` (totals, top 20 by time and by calls, in the JSON), CPU
seconds per container (cgroup `cpu.stat`) and anonymous memory at its end. The benchmark's own
queries run as another role and are left out. The longest transaction is sampled about twice a
second, so it is a lower bound.
Container CPU includes the health checks, and Postgres CPU also the benchmark's polling. `pg_stat_statements` is loaded in both Postgres for every run.

Each command measures once. Repeat it and report the median and range.

## Output and cleanup

Each run writes `harness/bench/results/<timestamp>-n<N>.json` (machine-readable, including queue
samples over time) and `.md` (markdown tables), and prints the tables. The results directory is
gitignored; paste the table for a run into the PR or an issue.

Cleanup is unconditional for the measurement run: both bench-only compose projects are removed
with `down -v` and the temporary work tree is deleted. The `rust-airflow:bench` tag is kept for the
next run; pass `--clean-image` on the final run (or run `docker image rm rust-airflow:bench`) to
remove it. The build uses a checkout-specific cache-mount id (so parallel image builds do not
contend on the shared `/build/target` cache) and `--no-cache-filter ui`.
