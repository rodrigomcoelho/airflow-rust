import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

RUST = "--rust" in sys.argv
LOCAL = os.environ.get("BT_EXECUTOR") == "LocalExecutor"
BASE = "http://localhost:8080"
TASKS = "airflow-scheduler" if LOCAL else "airflow-worker"
ENV = dict(os.environ)
if RUST:
    ENV.setdefault("AIRFLOW_IMAGE_NAME", ENV.get("BT_IMAGE") or "rust-airflow:bundle-test")
FAILED = []


def compose(*args, rust=RUST, check=True):
    files = ["docker-compose.yaml" if rust else "compose.reference.yaml", "harness/bundle/compose.yaml"]
    command = ["docker", "compose", "-p", "airflow-bundle-test", "--project-directory", "."]
    for file in files:
        command += ["-f", file]
    env = dict(ENV)
    if not rust:
        env.pop("AIRFLOW_IMAGE_NAME", None)
    done = subprocess.run(command + list(args), env=env, capture_output=True, text=True)
    if check and done.returncode:
        sys.exit(f"compose {' '.join(args)}:\n{done.stderr[-3000:]}")
    return done.stdout


def sh(service, script, check=True):
    return compose("exec", "-T", service, "bash", "-c", script, check=check)


def sql(query):
    out = compose("exec", "-T", "postgres", "psql", "-U", "airflow", "-d", "airflow", "-At", "-c", query)
    return [line.split("|") for line in out.splitlines()]


def api(method, path, body=None, token=[None]):
    if token[0] is None and path != "/auth/token":
        token[0] = api("POST", "/auth/token", {"username": "airflow", "password": "airflow"})["access_token"]
    request = urllib.request.Request(BASE + path, method=method, headers={"Content-Type": "application/json"})
    if token[0]:
        request.add_header("Authorization", f"Bearer {token[0]}")
    data = None if body is None else json.dumps(body).encode()
    try:
        with urllib.request.urlopen(request, data, timeout=60) as response:
            return json.load(response)
    except urllib.error.HTTPError as err:
        sys.exit(f"{method} {path}: {err.code} {err.read().decode()[:500]}")


def wait(what, ready, seconds=240):
    end = time.time() + seconds
    while time.time() < end:
        try:
            value = ready()
        except (OSError, KeyError, ValueError):
            value = None
        if value:
            return value
        time.sleep(2)
    print(f"FAIL timeout: {what}", flush=True)
    FAILED.append(what)


def check(label, seen, expected):
    ok = seen == expected
    print(f"{'ok  ' if ok else 'FAIL'} {label}: {seen}" + ("" if ok else f" (expected {expected})"), flush=True)
    if not ok:
        FAILED.append(label)


SHAS = {}


def label(sha):
    return SHAS.get(sha, sha or "NULL")


def push(name, force=False):
    """Commit `name`: the constant every task logs, plus whatever changed in the work tree."""
    orphan = "git checkout -q --orphan gone && " if force else ""
    after = "git branch -q -M main && " if force else ""
    sh(
        "gitserver",
        "set -e; export GIT_AUTHOR_NAME=bt GIT_AUTHOR_EMAIL=bt@example.com "
        "GIT_COMMITTER_NAME=bt GIT_COMMITTER_EMAIL=bt@example.com; cd /tmp/work; "
        f"{orphan}echo 'MARK = \"{name}\"' > common.py;"
        f"git add -A && git commit -qm {name} && {after}git push -qf origin main",
    )
    sha = sh("gitserver", "git -C /tmp/work rev-parse HEAD").strip()
    SHAS[sha] = name
    if force:
        sh("gitserver", "cd /tmp/git/repo.git && git reflog expire --all --expire=now && git gc -q --prune=now")
    wait(f"dags at {name}", lambda: sql(f"select count(*) from dag where bundle_version = '{sha}'")[0][0] == "7")
    return sha


def versions_of(table):
    return sorted({label(row[0]) for row in sql(f"select bundle_version from {table}")})


def trigger(dag, conf=None):
    body = {"logical_date": None, "conf": conf or {}}
    return api("POST", f"/api/v2/dags/{dag}/dagRuns", body)["dag_run_id"]


def runs(dag):
    return [row[0] for row in sql(f"select run_id from dag_run where dag_id = '{dag}' order by id")]


def state(dag, run):
    return sql(f"select state from dag_run where dag_id='{dag}' and run_id='{run}'")[0][0]


def finish(dag, run, seconds=600):
    wait(f"{dag} finished", lambda: state(dag, run) in ("success", "failed"), seconds)
    return state(dag, run)


def tasks(dag, run):
    out = api("GET", f"/api/v2/dags/{dag}/dagRuns/{run}/taskInstances")["task_instances"]
    return {ti["task_id"]: ti["state"] or "none" for ti in sorted(out, key=lambda ti: ti["task_id"])}


def marks(dag, run, since=0):
    """`{what: values}` of one run; `dagcb` comes from the dag processor."""
    out = {}
    for line in sh("airflow-apiserver", "cat /opt/airflow/logs/bt/marks 2>/dev/null || true").splitlines()[since:]:
        d, r, what, value = line.split()
        if (d, r) == (dag, run):
            out.setdefault(what, set()).add(value)
    return {what: "".join(sorted(values)) for what, values in sorted(out.items())}


def mark_lines():
    return len(sh("airflow-apiserver", "cat /opt/airflow/logs/bt/marks 2>/dev/null || true").splitlines())


def uniform(tasks_, value, dagcb=True):
    out = {}
    for task in tasks_:
        out[task] = out[f"cb:{task}"] = value
    if dagcb:
        out["dagcb"] = value
    return dict(sorted(out.items()))


def expect_run(name, dag, run, task_ids, value, version, since=0):
    check(f"{name} state", finish(dag, run), "success")
    wait(f"{name} dag callback", lambda: "dagcb" in marks(dag, run, since), 60)
    check(f"{name} logs", marks(dag, run, since), uniform(task_ids, value))
    check(f"{name} version", label(sql(f"select bundle_version from dag_run where dag_id='{dag}' and run_id='{run}'")[0][0]), version)


def gate(open_):
    sh("airflow-apiserver", "mkdir -p /opt/airflow/logs/bt; " + ("touch" if open_ else "rm -f") + " /opt/airflow/logs/bt/gate")


def running(dag, run, task="t1"):
    wait(f"{dag} {task} running", lambda: tasks(dag, run).get(task) == "running")


def recreate(*services, **env):
    ENV.update(env)
    compose("up", "-d", "--no-deps", "--force-recreate", "-t", "2", *services)


def checkouts(service):
    out = sh(service, "ls /tmp/airflow/dag_bundles/git/versions 2>/dev/null || true")
    return sorted(label(sha) for sha in out.split())


def services():
    names = ["postgres", "redis", "gitserver", "airflow-apiserver", "airflow-scheduler",
             "airflow-dag-processor", "airflow-triggerer"]
    return names if LOCAL else names + ["airflow-worker"]


def start():
    compose("down", "-v", "--remove-orphans", "-t", "2", check=False)
    # Copied, not mounted: the checkout may be outside what the Docker VM shares.
    compose("create", "gitserver")
    compose("cp", "harness/bundle/gitserver.py", "gitserver:/tmp/gitserver.py")
    compose("start", "gitserver")
    compose("cp", "harness/bundle/repo/.", "gitserver:/tmp/src")
    sh("gitserver", "mkdir /tmp/work && cp /tmp/src/*.py /tmp/work && cd /tmp/work && git init -q -b main && git remote add origin /tmp/git/repo.git")
    push_first()
    # Before the services: the dag processor reads the connection when it starts.
    compose("up", "-d", "--wait", "postgres", "redis")
    compose("run", "--rm", "airflow-init")
    compose("run", "--rm", "--no-deps", "airflow-apiserver", "airflow", "connections", "add", "git_bt",
            "--conn-type", "git", "--conn-host", "http://gitserver:8000/repo.git",
            "--conn-login", "bt", "--conn-password", "bt-token")
    compose("up", "-d", *services())
    wait("api", lambda: api("GET", "/api/v2/version"), 400)


def push_first():
    sh("gitserver", "cd /tmp/work && export GIT_AUTHOR_NAME=bt GIT_AUTHOR_EMAIL=bt@example.com "
       "GIT_COMMITTER_NAME=bt GIT_COMMITTER_EMAIL=bt@example.com && git add -A && git commit -qm A && git push -q origin main")
    SHAS[sh("gitserver", "git -C /tmp/work rev-parse HEAD").strip()] = "A"


def pinning():
    print("## 1 versions recorded")
    wait("7 dags", lambda: sql("select count(*) from dag where not is_stale")[0][0] == "7", 400)
    wait("dag_bundle version", lambda: sql("select version from dag_bundle where name='git'")[0][0], 60)
    check("dag", versions_of("dag"), ["A"])
    check("dag_version", versions_of("dag_version"), ["A"])
    check("dag_bundle", [label(sql("select version from dag_bundle where name='git'")[0][0])], ["A"])

    print("## 2 commit pushed mid-run; 4 disable_bundle_versioning")
    gate(False)
    for dag in ("pinned", "unversioned", "sched", "producer", "consumer", "parent", "child"):
        api("PATCH", f"/api/v2/dags/{dag}", {"is_paused": False})
    old = {"api": ("pinned", trigger("pinned"))}
    free = trigger("unversioned")
    trigger("producer")
    trigger("parent")
    old["scheduled"] = ("sched", wait("scheduled run", lambda: runs("sched"))[0])
    api("POST", "/api/v2/backfills", {"dag_id": "sched", "from_date": "2026-01-02T00:00:00Z",
                                      "to_date": "2026-01-02T00:00:00Z"})
    old["backfill"] = ("sched", wait("backfill run", lambda: [r for r in runs("sched") if r.startswith("backfill")])[0])
    old["asset"] = ("consumer", wait("asset run", lambda: runs("consumer"))[0])
    old["TriggerDagRunOperator"] = ("child", wait("child run", lambda: runs("child"))[0])
    for dag, run in [*old.values(), ("unversioned", free)]:
        running(dag, run)
    count = sql("select count(*) from dag_version")[0][0]
    push("B")
    new = trigger("pinned")
    check("dag_version count unchanged", sql("select count(*) from dag_version")[0][0], count)
    gate(True)
    for name, (dag, run) in old.items():
        expect_run(f"{name} run of A", dag, run, ["t1", "t2", "t3"] if dag == "pinned" else ["t1", "t2"], "A", "A")
    expect_run("new run", "pinned", new, ["t1", "t2", "t3"], "B", "B")
    check("unversioned state", finish("unversioned", free), "success")
    check("unversioned version", label(sql(f"select bundle_version from dag_run where run_id='{free}' and dag_id='unversioned'")[0][0]), "NULL")
    check("unversioned t2 follows latest", marks("unversioned", free).get("t2"), "B")

    print("## 3 new task, clear, mark")
    sh("gitserver", "cd /tmp/work && sed -i 's/>> Deferred(task_id=\"t3\")$/>> Deferred(task_id=\"t3\") >> Step(task_id=\"t4\")/' flow.py")
    push("C")
    wait("t4 serialized", lambda: sql("select count(*) from dag_version where dag_id='pinned'")[0][0] == "2")
    latest = trigger("pinned")
    expect_run("run after C", "pinned", latest, ["t1", "t2", "t3", "t4"], "C", "C")
    a_run = old["api"][1]
    check("A run keeps its shape", sorted(tasks("pinned", a_run)), ["t1", "t2", "t3"])
    for name, run, latest_version, value, ids in (
            ("clear A run pinned", a_run, False, "A", ["t1", "t2", "t3"]),
            ("clear B run on latest", new, True, "C", ["t1", "t2", "t3", "t4"])):
        since = mark_lines()
        api("POST", "/api/v2/dags/pinned/clearTaskInstances",
            {"dry_run": False, "dag_run_id": run, "only_failed": False, "run_on_latest_version": latest_version})
        wait("cleared", lambda: state("pinned", run) != "success", 30)
        expect_run(name, "pinned", run, ids, value, value, since)
    # As the reference: marking failed leaves the finished downstream tasks cleared, not failed.
    for new_state, downstream in (("failed", "none"), ("success", "success")):
        api("PATCH", f"/api/v2/dags/pinned/dagRuns/{a_run}/taskInstances/t1",
            {"new_state": new_state, "include_downstream": True})
        check(f"mark {new_state} downstream", tasks("pinned", a_run),
              {"t1": new_state, "t2": downstream, "t3": downstream})


def restart():
    print("## 5 restart mid-run, git server down")
    gate(False)
    run = trigger("pinned")
    running("pinned", run)
    push("D")
    recreate("airflow-dag-processor", TASKS)
    gate(True)
    expect_run("run of C across restart", "pinned", run, ["t1", "t2", "t3", "t4"], "C", "C")

    gate(False)
    run = trigger("pinned")
    running("pinned", run)
    compose("stop", "-t", "2", "gitserver")
    recreate(TASKS)
    gate(True)
    print(f"info git down, empty disk: run {finish('pinned', run, 400)}, tasks {tasks('pinned', run)}, logs {marks('pinned', run)}", flush=True)
    compose("start", "gitserver")
    since = mark_lines()
    api("POST", "/api/v2/dags/pinned/clearTaskInstances",
        {"dry_run": False, "dag_run_id": run, "only_failed": False, "run_on_latest_version": False})
    wait("cleared", lambda: state("pinned", run) not in ("success", "failed") or mark_lines() > since, 30)
    expect_run("after git is back", "pinned", run, ["t1", "t2", "t3", "t4"], "D", "D", since)


def vanished():
    print("## 6 callback checkout of a force-pushed commit")
    gate(False)
    run = trigger("pinned")
    running("pinned", run)
    push("E", force=True)
    recreate("airflow-dag-processor")
    gate(True)
    check("run of D state", finish("pinned", run), "success")
    time.sleep(30)
    seen = marks("pinned", run)
    check("task logs from the worker's cached D", {k: v for k, v in seen.items() if k != "dagcb"}, uniform(["t1", "t2", "t3", "t4"], "D", False))
    check("dag callback skipped", seen.get("dagcb"), None)
    after = trigger("pinned")
    expect_run("next run", "pinned", after, ["t1", "t2", "t3", "t4"], "E", "E")
    log = compose("logs", "--no-log-prefix", "airflow-dag-processor")
    print("info dag processor on the failed checkout: " + next((line[:300] for line in log.splitlines()
          if "initializ" in line.lower() or "callback" in line.lower() and "error" in line.lower()), "no error line"), flush=True)
    cid = compose("ps", "-q", "airflow-dag-processor").strip()
    restarts = subprocess.run(["docker", "inspect", "-f", "{{.RestartCount}}", cid], capture_output=True, text=True).stdout.strip()
    check("dag processor restarts", restarts, "0")


def cleanup():
    print("## 7 stale checkout cleanup")
    # The reference Celery worker's cleanup process cannot read a connection from the database,
    # so this step also gives it as an environment variable.
    connection = json.dumps({"conn_type": "git", "host": "http://gitserver:8000/repo.git",
                             "login": "bt", "password": "bt-token"})
    recreate("airflow-dag-processor", TASKS, BT_CONN=connection, BT_CLEANUP_INTERVAL="20",
             BT_CLEANUP_AGE="1", BT_CLEANUP_MIN="0")
    # `producer` below must be the only run on F: a gated consumer of it would hold F.
    api("PATCH", "/api/v2/dags/consumer", {"is_paused": True})
    gate(False)
    held = trigger("pinned")
    running("pinned", held)
    push("F")
    short = trigger("producer")
    check("short run of F", finish("producer", short), "success")
    wait("callback of F", lambda: "dagcb" in marks("producer", short), 60)
    wait("unused versions removed", lambda: checkouts(TASKS) == ["E"] and checkouts("airflow-dag-processor") == [], 120)
    check("worker checkouts (E held)", checkouts(TASKS), ["E"])
    check("dag processor checkouts", checkouts("airflow-dag-processor"), [])
    gate(True)
    expect_run("held run", "pinned", held, ["t1", "t2", "t3", "t4"], "E", "E")
    since = mark_lines()
    api("POST", "/api/v2/dags/producer/clearTaskInstances",
        {"dry_run": False, "dag_run_id": short, "only_failed": False, "run_on_latest_version": False})
    wait("cleared", lambda: mark_lines() > since, 60)
    expect_run("removed version checked out again", "producer", short, ["t1"], "F", "F", since)
    errors = [line[:300] for line in compose("logs", "--no-log-prefix", "airflow-dag-processor", TASKS).splitlines()
              if "stale bundle cleanup:" in line or "FileNotFoundError" in line]
    check("cleanup errors", errors[:3], [])


def rollback():
    print("## 8 rollback to 3.4.1 with pinned runs in flight")
    for name in ("BT_CONN", "BT_CLEANUP_INTERVAL", "BT_CLEANUP_AGE", "BT_CLEANUP_MIN"):
        ENV.pop(name, None)
    gate(True)
    deferred = trigger("pinned", {"defer": 240})
    wait("deferred", lambda: tasks("pinned", deferred).get("t3") == "deferred", 120)
    compose("stop", "-t", "30", "airflow-scheduler", *([] if LOCAL else [TASKS]))
    waiting = trigger("pinned")
    push("G")
    # Only the Airflow containers: the git server keeps its repository.
    airflow = [name for name in services() if name.startswith("airflow-")]
    compose("stop", "-t", "30", *airflow)
    compose("rm", "-f", "airflow-init", *airflow)
    compose("up", "-d", *services(), rust=False)
    wait("reference api", lambda: api("GET", "/api/v2/version"), 400)
    for name, run in (("deferred run", deferred), ("run not yet scheduled", waiting)):
        expect_run(f"{name} after rollback", "pinned", run, ["t1", "t2", "t3", "t4"], "F", "F")


def main():
    if RUST and "AIRFLOW_IMAGE_NAME" not in os.environ and not os.environ.get("BT_IMAGE"):
        subprocess.run(["docker", "build", "-q", "-t", ENV["AIRFLOW_IMAGE_NAME"], "."], check=True,
                       stdout=subprocess.DEVNULL)
    # Port 8080: the shared reference stack stops for the run and comes back after it.
    reference = ["docker", "compose", "-p", "airflow-original", "-f", "compose.reference.yaml",
                 "-f", "compose.harness.yaml"]
    was_up = subprocess.run(reference + ["ps", "-q", "--status", "running"], capture_output=True).stdout.strip()
    if was_up:
        subprocess.run(reference + ["stop"], check=True, capture_output=True)
    try:
        start()
        pinning()
        restart()
        vanished()
        cleanup()
        if os.environ.get("BT_ROLLBACK"):
            rollback()
    finally:
        if not os.environ.get("BT_KEEP"):
            compose("down", "-v", "--remove-orphans", "-t", "2", rust=RUST, check=False)
        if was_up:
            subprocess.run(reference + ["up", "-d"], capture_output=True)
    print(f"{len(FAILED)} failed")
    sys.exit(1 if FAILED else 0)


main()
