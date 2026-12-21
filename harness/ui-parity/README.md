# UI parity harness

Per-route acceptance gate for the Dioxus rewrite (ADR decision 16). It loads one deterministic
fixture dataset into the metadata database, renders the reference React UI and the Rust UI against
it, and compares text, states, computed styles and pixels on the same machine and browser.

The ownership manifest lists only routes whose Rust implementation is owned, one file per unit
under `routes/`. The parity test compares React and Rust for every listed route and variant; the
always-on **React baseline capture** still runs on both CI architectures and proves login,
fixtures, theme, RTL and screenshots work.

## Run

```sh
cd harness/ui-parity
npm ci
npx playwright install --with-deps chromium

bash ../../harness/ui-parity/run.sh            # React baseline on both themes/locales
bash ../../harness/ui-parity/run.sh parity     # React vs Rust for every route in the manifest
bash ../../harness/ui-parity/run.sh teams      # React with SimpleAuthManager and two teams
UI_PARITY_TEAMS_RUST=1 bash ../../harness/ui-parity/run.sh teams  # React and Rust teams stack
bash ../../harness/ui-parity/run.sh --keep     # keep the stack for inspection
```

`run.sh` starts a fixture-only stack with Docker (`compose.yaml`): postgres, redis and the api-server
that serves the reference React UI. It generates fixture-only Fernet/JWT keys under `.state/`
(gitignored), runs `airflow db migrate`, creates the `airflow/airflow` admin, loads the fixtures and
waits for `/api/v2/monitor/health`. Url overrides: `UI_PARITY_REACT_URL` (default
`http://localhost:8080`) and `UI_PARITY_RUST_URL` (default `http://localhost:8081`).

`parity` also starts the second api-server with `AIRFLOW__RUST_UI__MODE=rust` (profile `rust`). The
runner refuses to compare unless the Rust page identifies itself (see contracts below). Nothing is
gated on a comparison until at least one route is listed.

To compare both UIs below a path, as with `[api] base_url = https://host/airflow/`, set
`UI_PARITY_BASE_PATH` (no trailing slash). The upstream and access specs assume the root, so select
the parity spec:

```sh
UI_PARITY_BASE_PATH=/airflow bash ../../harness/ui-parity/run.sh parity tests/parity.spec.ts --grep "RT-26|RT-01"
```

`node --test` covers the pure comparison code:

```sh
npm run test:unit
npm run typecheck
```

## Fixtures

`scripts/seed.sh` is idempotent and owns everything the pages read. `fixtures/seed.sql` inserts the
entities, DAG rows, runs and task instances; the `serialized_dag` rows are produced at load time by
the image's own `dagproc_child.py` from `fixtures/dags/*.py`, so the fixture cannot drift from the
3.4.1 serializer.

| Fixture | Contents |
|---|---|
| `ui_parity_healthy` | 5 tasks, one successful run with queued → running → success timestamps |
| `ui_parity_failed` | failed run after retries, one `upstream_failed` task and a `cleanup` task |
| `ui_parity_states` | paused DAG, running run with one task instance in every display state (`success`, `failed`, `upstream_failed`, `running`, `queued`, `scheduled`, `skipped`, `up_for_retry`, `deferred`, `awaiting_input`) plus a task group; a second run in `queued` |
| Lists | pools (`default_pool`, `ui_parity_pool`), variables, HTTP/Postgres connections, two active assets with events and producer references |
| Detail data | XComs, a HITL detail, task and run notes, one log file per representative task, audit log events |

Every timestamp is relative to **2026-01-15T12:00:00Z**, declared in `routes.json` as `now`. The
browser gets `page.clock.setFixedTime(now)` and the `UTC` timezone, so relative times and durations
render identically on every run. No scheduler, worker, triggerer or dag-processor runs: nothing
moves between the two captures.

Rerun the seed alone with `bash harness/ui-parity/scripts/seed.sh` while the stack is up (restart
the api-server afterwards to drop its serialized-DAG cache).

## Route manifest

`routes.json` carries the manifest clock (`now`) and an empty `routes` array. Each unit adds one
`routes/<unit>.json` file with its own route objects; the loader merges every file in filename
order, so a unit never edits a shared list.

```json
[
  {
    "id": "RT-26",
    "path": "/pools",
    "ready": "main",
    "themes": ["light", "dark"],
    "locales": ["en-US", "ar"]
  }
]
```

The unit id is the MAP unit (`RT-26`), so the adapted upstream specs can decide whether their
route exists.

Defaults: both themes, `en-US` and `ar` (Arabic exercises RTL), `maxDiffPixelRatio: 0.001` (0.1%),
no masks, viewport screenshot. RT-26 lists only `en-US` for now: its count and slot numbers come
from `formatNumber`, and the kit formatter is ASCII until FND-03 port lands locale-aware digits
(`Intl.NumberFormat("ar")` yields Arabic-Indic digits in React, so the text comparison would fail).
Add `ar` back with the i18n unit. `ready` is the CSS selector that proves the fixture rendered.
`mask` hides unstable regions (charts, canvases) in both screenshots with the same color.

RT-27's `/configs` sets `skipText`: the fixture stack runs React with
`AIRFLOW__RUST_UI__MODE=react` and Rust with `rust`, and `conf.as_dict` surfaces that unknown
`AIRFLOW__*` variable as the last `[rust_ui] mode` row. Pixel and computed-style comparisons still
run; the differing row is below the viewport.

For each route and variant the runner captures React, then Rust, and requires:

- no uncaught page errors and no HTTP 4xx/5xx on either side (except `GET /ui/dependencies` 404,
  the empty graph the asset detail pages expect);
- the same final path + query and `document.title`;
- equal body text after whitespace/Unicode normalization (`skipText` opts out);
- equal computed styles and geometry for every `data-testid` group and for `header`, `nav`, `main`,
  `h1`, `h2`, `table`, `thead`, `thead th`, `tbody tr`, `[data-testid="state-badge"]` (0.5 px
  tolerance on box metrics);
- `pixelmatch`, Chromium only, `threshold: 0.1`, `includeAA: false`, ≤0.1% differing pixels.

Artifacts land in `artifacts/{react,rust,diffs}/` with the same stem per route/theme/locale
(`RT-26-light-ar.png`). Metrics are compared against the **React capture from the same run**, so no
arch-specific golden PNGs are committed; the CI job uploads the artifacts for review.

## Adapted upstream tests

`tests/upstream/` adapts the read-only cases of these 3.4.1 specs (Apache header retained, source
noted in the file) and runs each assertion against both deployments:

| Upstream spec | Unit | Run when |
|---|---|---|
| `dags-list.spec.ts` | `RT-02` | route owned |
| `pools.spec.ts` | `RT-26` | route owned |
| `connections.spec.ts` | `RT-24` | route owned |
| `variables.spec.ts` | `RT-25` | route owned |
| `home-dashboard.spec.ts` | `RT-01` | route owned |

They skip while the unit is unowned, so an empty manifest is green. The read-only display cases run;
mutation-driven cases (trigger, HITL submission) stay in the upstream suite because they mutate the
shared fixture database.

## Per-Dag grants

`tests/access/grants.spec.ts` calls `/ui/api` as users who cannot read every Dag and compares the rows
with what the reference REST API answers to the same user. It loads `fixtures/restricted-up.sql` (two
users, a second Dag in the healthy Dag's file, three import errors, one audit row) and removes it with
`restricted-down.sql`, so the captured pages never show those rows. `tests/support/access.ts` does
this for every spec in `tests/access`; a new filtered read adds its spec there. No id of an unreadable
fixture Dag may appear in the body.

## Teams

FAB has no multi-team support, so the default stack cannot show a team. `run.sh teams` starts the
same fixtures on `apache/airflow:3.4.1` with SimpleAuthManager and `core.multi_team`
(`compose.teams.yaml`), and `fixtures/teams.sql` splits the rows between `team_a` and `team_b`.
`tests/teams/teams.spec.ts` then checks the reference as an admin and as `team_a_op`, an `op` of
`team_a`: team columns, the Dag list filter, the team field of the forms, the rows each list hides and
the 403s. 3.4.1 does not scope `/jobs` to the caller's teams.

With `UI_PARITY_TEAMS_RUST=1` the stack also starts `airflow-apiserver-rust` (port 8081) with the
same `SimpleAuthManager` users (`airflow`, `team_a_op`, `team_b_op`) and `core.multi_team`.
`tests/teams/teams.spec.ts` then compares React and Rust, and `tests/teams/no-leak.spec.ts` sweeps
every fixture page route and `/ui/api` server function for the three users, checking the
cross-team rows and 403s. Both stacks use port 8080: stop a kept one first.

## Contracts with the fullstack unit

1. **Rust marker.** The Dioxus `index.html` emits `<meta name="airflow-ui" content="rust">`, so the
   runner can tell the two deployments apart. Without it the runner fails with "only React is being
   served"; this prevents a false green when `AIRFLOW__RUST_UI__MODE=rust` is ignored.
2. **Fixed SSR clock.** Browser-side relative times are frozen by Playwright. A page that renders
   relative times in SSR also needs `AIRFLOW__RUST_UI__FIXED_NOW=2026-01-15T12:00:00Z` (or
   equivalent) so the server output matches the frozen browser clock. `/pools` has no timestamps,
   so RT-26 does not need it yet.
3. **Route manifest.** `routes/<unit>.json` is the harness manifest, not the `route_ownership.rs`
   table: the two are kept in sync by hand when a route family lands (the harness does not parse
   Rust).

The `--ui-fixtures` api-server mode from the decision is not used yet: the seed writes the same
metadata rows the real stack stores, which works for both the React BFF and the future Rust server
functions. Switching to a fixture server later does not change the tests.

## Determinism

Chromium only, viewport 1440×900, DPR 1, UTC, `en-US`/`ar`, animations and transitions off, caret
hidden, fonts awaited, network idle, pointer parked, active element blurred, fixed clock. Charts and
other canvases must be masked per route until they are pixel-comparable.

## CI

`.github/workflows/ui-parity.yml`:

- **react-baseline** runs on `ubuntu-latest` and `ubuntu-24.04-arm` with the published multi-arch
  image, executes `run.sh react`, and uploads the React artifacts. This is the always-on proof that
  baseline capture works on both architectures. The amd64 job also runs `run.sh teams`.
- **parity** runs on `ubuntu-latest`; with an empty manifest it runs the manifest unit test
  (0 routes) and passes. When a route is added it builds the image from the PR, runs `run.sh parity`
  and uploads React, Rust and diff artifacts. The route count is the merged total of
  `routes/*.json`.
- One more **parity** runner, in parallel with the shards, serves both UIs under `/airflow` and runs
  the `@base-path` tests plus a few light routes. The selection is the job's `--grep`.
