#!/usr/bin/env python3
"""Build harness/fixtures/rust/inputs/http.jsonl: the curated corpus for app record --http.

Read-only on purpose: layer A (this corpus) never mutates the stack, so it can run on a warm
stack without --db-reset. Auth uses a dev-only token with exp=2100 signed with the .env
secret; it is not a credential and grants nothing outside the local stack.
"""
import json
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
TOKEN = (ROOT / ".dev-token").read_text().strip()
AUTH = {"Authorization": f"Bearer {TOKEN}"}
DAG = "example_bash_operator"

CASES = [
    # public surface
    ("GET", "/api/v2/version", {}),
    ("GET", "/api/v2/monitor/health", {}),
    ("GET", "/api/v2/config", AUTH),
    ("GET", "/api/v2/config/section/core/option/executor", AUTH),
    ("GET", "/api/v2/config/section/core/option/does_not_exist", AUTH),
    # dags: pagination, ordering, boundaries
    ("GET", "/api/v2/dags?limit=2&order_by=dag_id", AUTH),
    ("GET", "/api/v2/dags?limit=0", AUTH),
    ("GET", f"/api/v2/dags?limit=500&order_by=-dag_id", AUTH),
    ("GET", "/api/v2/dags?limit=1&offset=999999", AUTH),
    ("GET", "/api/v2/dags?order_by=nope", AUTH),
    ("GET", "/api/v2/dags?limit=-1", AUTH),
    ("GET", "/api/v2/dags?dag_id=example_bash_operator", AUTH),
    # dags: one resource and its sub-resources
    ("GET", f"/api/v2/dags/{DAG}", AUTH),
    ("GET", "/api/v2/dags/does_not_exist", AUTH),
    ("GET", f"/api/v2/dags/{DAG}/details", AUTH),
    ("GET", f"/api/v2/dags/{DAG}/tasks", AUTH),
    ("GET", f"/api/v2/dags/{DAG}/tasks/runme_0", AUTH),
    ("GET", f"/api/v2/dags/{DAG}/dagVersions", AUTH),
    ("GET", f"/api/v2/dags/{DAG}/dagRuns?limit=1", AUTH),
    ("GET", f"/api/v2/dagSources/{DAG}", AUTH),
    # families (dagWarnings and jobs are liveness snapshots: covered by monitor/health
    # and `airflow jobs check`, not by a byte-stable body)
    ("GET", "/api/v2/dagBundles", AUTH),
    ("GET", "/api/v2/dagTags", AUTH),
    ("GET", "/api/v2/importErrors", AUTH),
    ("GET", "/api/v2/pools", AUTH),
    ("GET", "/api/v2/variables", AUTH),
    ("GET", "/api/v2/connections", AUTH),
    ("GET", "/api/v2/plugins", AUTH),
    ("GET", "/api/v2/providers", AUTH),
    ("GET", "/api/v2/eventLogs?limit=1&dag_id=__none__", AUTH),
    ("GET", "/api/v2/backfills", AUTH),
    ("GET", "/api/v2/assets", AUTH),
    ("GET", "/api/v2/assets/aliases", AUTH),
    # traps
    ("GET", "/api/v2/dags?limit=1", {}),                     # unauthenticated
    ("GET", "/api/v2/dags/%F0%9F%98%80", AUTH),              # emoji id
    ("GET", "/api/v2/dags/", AUTH),                          # trailing slash
    ("GET", f"/api/v2/dags/{DAG}/dagVersions/nope", AUTH),   # non-numeric version
    ("HEAD", "/api/v2/version", {}),                         # method not allowed
]

out = ROOT / "harness" / "fixtures" / "rust" / "inputs" / "http.jsonl"
out.parent.mkdir(parents=True, exist_ok=True)
with out.open("w") as f:
    for method, path, headers in CASES:
        f.write(json.dumps({"method": method, "path": path, "headers": headers}) + "\n")
print(f"{len(CASES)} cases -> {out}")
