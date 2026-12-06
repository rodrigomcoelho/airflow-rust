# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""Parity fixture for the Dioxus UI plugin host (ADR-110).

Exercises every UI extension type: external views (nav and entity-scoped iframes), React apps
(inline slots, nav page, Dag-run tab), link and React UI actions, a FastAPI app and the legacy FAB
entries. The HITL Review React action is the first parity case because the real HITL plugin
externalises Chakra and Emotion and uses the `open`/`onClose`/`triggerRef` action contract.

The assets are served from this module's directory so the plugin works when the files are copied
into the deployment plugin folder; see README.md.
"""

from __future__ import annotations

from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse, HTMLResponse

from airflow.plugins_manager import AirflowPlugin

BASE = "/plugin-fixture"
ASSETS = Path(__file__).resolve().parent

app = FastAPI(title="Airflow plugin fixture")


@app.get("/", response_class=HTMLResponse)
def index() -> str:
    return "<html><body><h1>Plugin fixture</h1><p>FastAPI app mounted by the fixture plugin.</p></body></html>"


@app.get("/embed", response_class=HTMLResponse)
def embed() -> HTMLResponse:
    """The iframe page; the fixture only needs to show the query it was given."""
    body = (ASSETS / "embed.html").read_text(encoding="utf-8")
    return HTMLResponse(body)


@app.get("/bundle.js")
def bundle() -> FileResponse:
    return FileResponse(ASSETS / "fixture_bundle.js", media_type="text/javascript")


@app.get("/icon.svg")
def icon() -> FileResponse:
    # A small SVG so the fixture also exercises icon selection and dark-mode fallback.
    return FileResponse(ASSETS / "icon.svg", media_type="image/svg+xml")


try:
    from flask_appbuilder import BaseView
except ImportError:  # FAB is an optional provider; the UI fixture still loads without it.
    BaseView = object  # type: ignore[misc,assignment]


class FixtureFabView(BaseView):
    """Legacy FAB view; the FAB provider owns the real mount at /pluginsv2."""

    route_base = "/fixture-fab"


class PluginFixture(AirflowPlugin):
    """The fixture plugin."""

    name = "plugin_fixture"

    fastapi_apps = [
        {
            "app": app,
            "url_prefix": BASE,
            "name": "Plugin fixture",
        }
    ]

    external_views = [
        {
            "name": "Fixture Embedded",
            "href": f"{BASE}/embed?dag={{DAG_ID}}&run={{RUN_ID}}&task={{TASK_ID}}",
            "url_route": "fixture-embedded",
            "destination": "nav",
            "category": "fixture",
            "icon": f"{BASE}/icon.svg",
        },
        {
            "name": "Fixture Run Embed",
            "href": f"{BASE}/embed?dag={{DAG_ID}}&run={{RUN_ID}}",
            "url_route": "fixture-run-embed",
            "destination": "dag_run",
            "applies_to": {"state": ["failed"]},
        },
        {
            "name": "Fixture External Link",
            "href": "https://example.com/airflow-plugin",
            "destination": "nav",
            "category": "fixture",
        },
    ]

    react_apps = [
        {
            "name": "Fixture Base",
            "bundle_url": f"{BASE}/bundle.js",
            "destination": "base",
        },
        {
            "name": "Fixture Dashboard",
            "bundle_url": f"{BASE}/bundle.js",
            "destination": "dashboard",
        },
        {
            "name": "Fixture Dag Overview",
            "bundle_url": f"{BASE}/bundle.js",
            "destination": "dag_overview",
            "applies_to": {"dag.tags.name": ["fixture"]},
        },
        {
            "name": "Fixture Task Overview",
            "bundle_url": f"{BASE}/bundle.js",
            "destination": "task_overview",
            "applies_to": {"dag.tags.name": ["fixture"]},
        },
        {
            "name": "Fixture React Page",
            "bundle_url": f"{BASE}/bundle.js",
            "url_route": "fixture-react-page",
            "destination": "nav",
            "category": "fixture",
        },
        {
            "name": "Fixture Run Tab",
            "bundle_url": f"{BASE}/bundle.js",
            "url_route": "fixture-run-tab",
            "destination": "dag_run",
        },
    ]

    ui_actions = [
        {
            "name": "Fixture Dag Link",
            "action_type": "link",
            "destination": "dag",
            "href": "/dags/{DAG_ID}?fixture=1",
        },
        {
            "name": "Fixture Run Link",
            "action_type": "link",
            "destination": "dag_run",
            "href": "https://example.com/runs/{RUN_ID}",
            "applies_to": {"state": ["failed"]},
        },
        {
            "name": "Fixture Task Link",
            "action_type": "link",
            "destination": "task_instance",
            "href": f"{BASE}/embed?dag={{DAG_ID}}&run={{RUN_ID}}&task={{TASK_ID}}&map={{MAP_INDEX}}&region={{REGION_ID}}",
        },
        {
            "name": "HITL Review",
            "action_type": "react",
            "destination": "task_instance",
            "bundle_url": f"{BASE}/bundle.js",
            "applies_to": {"state": ["failed", "up_for_retry"]},
        },
    ]

    appbuilder_views = [
        {
            "name": "Fixture FAB View",
            "category": "Fixture",
            "view": FixtureFabView(),
        }
    ]
    appbuilder_menu_items = [
        {
            "name": "Fixture FAB Menu",
            "href": f"{BASE}/",
            "category": "Fixture",
        }
    ]
