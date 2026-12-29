# Plugin fixture for the Dioxus UI plugin host

One Airflow 3.4.1 plugin that exercises every UI extension type the Rust UI has to keep working.
It is the parity fixture for ADR-110 and MAP open question 3; the HITL Review action is the first
parity case because it is the plugin that externalises Chakra and Emotion.

## Contents

| file | purpose |
|---|---|
| `plugin_fixture.py` | `AirflowPlugin` registering external views, React apps, UI actions, a FastAPI app and legacy FAB entries |
| `fixture_bundle.js` | self-contained UMD-style bundle for every React app and action (no build step) |
| `embed.html` | page served by the fixture FastAPI app inside the iframe views |
| `icon.svg` | icon served by the fixture FastAPI app for the external view |
| `plugin_fixture.json` | golden `GET /api/v2/plugins` response used by the Rust SSR tests |

## Enable it

The fixture is not under the deployment's plugin folder, so a normal `docker compose up` does not
load it and API/UI parity baselines stay unchanged. Copy or mount it when exercising the plugin
host:

```sh
cp harness/fixtures/plugins/plugin_fixture.py plugins/
# the module serves fixture_bundle.js from its own directory, so also copy the assets
cp harness/fixtures/plugins/fixture_bundle.js harness/fixtures/plugins/embed.html harness/fixtures/plugins/icon.svg plugins/
```

Or mount the directory with the other plugin files in a dedicated compose override. The FastAPI
app is mounted at `/plugin-fixture`; open `/plugin/fixture-embedded` for the nav iframe and
`/dags/<dag>/runs/<run>` for the run-scoped tab.

## What it covers

- `external_views`: a nav iframe with `{DAG_ID}`/`{RUN_ID}`/`{TASK_ID}` tokens and an icon, a
  `dag_run` iframe gated by `applies_to: {state: [failed]}`, and a plain external link.
- `react_apps`: `base`, `dashboard`, `dag_overview`, `task_overview`, a nav page and a
  `dag_run` tab; the overview apps are gated by Dag tags so the `applies_to` path is exercised.
- `ui_actions`: a native `dag` link, an external `dag_run` link gated by run state, a
  `task_instance` link using `{MAP_INDEX}`/`{REGION_ID}`, and the **HITL Review** React action
  gated by task state.
- legacy FAB: a named `appbuilder_views` entry so the nav shows `legacy-fab-views`, plus an
  `appbuilder_menu_items` entry.
- `fastapi_apps`: serves the iframe page and the bundle from the plugin's own prefix.

The bundle follows the official plugin contract: it reads `React`, `ReactJSXRuntime`,
`ChakraUI` and `EmotionReact` from `globalThis`, registers its components by name (and the first
one as `AirflowPlugin`), and wraps the HITL surface in the host's Chakra system. Do not rename the
components without updating `plugin_fixture.py` and `plugin_fixture.json`.
