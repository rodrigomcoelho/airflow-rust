"""Judge the files that run.sh wrote against the soak criteria of RELEASING.md. Exit 1 on a failure."""

import collections
import math
import re
import statistics as st
import sys

# Minutes between the runs of each time-scheduled Dag in soak.py.
PERIODS = {"soak_etl": 1, "soak_mapped": 3, "soak_defer": 2, "soak_retry": 3, "soak_sensor": 5, "soak_long": 10}
# The long-running containers of the compose file, each of which every sample must hold.
SERVICES = [f"-{s}-1" for s in ("apiserver", "scheduler", "dag-processor", "triggerer", "worker", "postgres", "redis")]
# Memory compares the last hour with hour 2, so it needs a third hour.
MEMORY_MIN_S = 3 * 3600
CONNECTIONS_MIN_S = 2 * 3600

S = sys.argv[1]


def read(name):
    with open(f"{S}/{name}", errors="replace") as f:
        return f.read().splitlines()


t0, end = int(read("t0")[0]), int(read("end")[0])
db = [[int(x) for x in line.split("|")] for line in read("db.psv") if line.strip()]
last = db[-1][0]
dur = end - t0
results = []


def check(name, ok, detail):
    results.append((name, {True: "PASS", False: "FAIL", None: "not evaluated"}[ok], detail))


# A sampler or load loop that died would otherwise pass every criterion.
api = [line.split() for line in read("api.log")]
check("0. the run is complete", len(db) >= 0.8 * dur / 60 and last >= end - 180 and api and int(api[-1][0]) >= end - 180 and db[-1][11] > 0,
      f"{len(db)} samples over {(last - t0) / 3600:.2f} h, {len(api)} API calls, {db[-1][11]} successful runs")

# The stack is new, so any restart counts, also one during startup.
bad = collections.Counter()
seen = collections.Counter()
for line in read("containers.psv"):
    _, name, restarts, oom, status, health, _ = line.split("|")
    if "init" in name:
        continue
    seen.update(s for s in SERVICES if name.endswith(s))
    if int(restarts) or oom == "true" or status != "running" or health != "healthy":
        bad[(name, restarts, oom, status, health)] += 1
absent = [s.strip("-1") for s in SERVICES if seen[s] < 0.8 * dur / 60]
check("1. no restart or OOM, always healthy", not bad and not absent,
      f"{dict(bad) or ''} {'missing samples: ' + ', '.join(absent) if absent else ''}".strip())

column = lambda i: max(r[i] for r in db)
check("2. no failed task or run", column(8) == 0 and column(9) == 0, f"tasks {column(8)}, runs {column(9)}")

stuck = dict(zip(("queued", "running", "deferred", "retry", "runs"), (column(i) for i in range(3, 8))))
check("3. no stuck work", not any(stuck.values()), str(stuck))

errors = read("errors.log")
fatal = [line for line in errors if re.search("panic|error|fatal|traceback", line, re.I)]
check("4. no panic or error line", not fatal and column(12) == 0,
      f"{len(fatal)} error lines, {len(errors) - len(fatal)} warnings, {column(12)} import errors")

UNIT = {"G": 1024, "M": 1, "K": 1 / 1024}
memory = collections.defaultdict(list)
for line in read("mem.psv"):
    ts, name, usage = line.split("|")[:3]
    value = usage.split("/")[0].strip()
    memory[name].append((int(ts), float(re.sub("[A-Za-z]", "", value)) * UNIT.get(re.sub("[0-9.]", "", value)[0], 1 / 1024**2)))
absent = [s.strip("-1") for s in SERVICES if sum(len(v) for n, v in memory.items() if n.endswith(s)) < 0.8 * dur / 60]
if absent:
    check("5. memory", False, "missing samples: " + ", ".join(absent))
elif dur < MEMORY_MIN_S:
    check("5. memory", None, "needs at least 3 h")
else:
    over, rows = [], []
    for name, samples in sorted(memory.items()):
        hour2 = st.median(v for t, v in samples if t0 + 3600 <= t < t0 + 7200)
        final = st.median(v for t, v in samples if t >= last - 3600)
        after = [(t, v) for t, v in samples if t >= t0 + 3600]
        slope = st.linear_regression(*zip(*after)).slope * 3600
        rows.append(f"{name} {hour2:.0f}->{final:.0f} MiB ({slope:+.1f}/h)")
        if final > hour2 * 1.15 + 20:
            over.append(name)
    check("5. memory", not over, "; ".join(rows))

conns = lambda a, b: st.median(r[1] for r in db if a <= r[0] < b)
ok = column(1) < 80 and column(2) == 0
detail = f"max {column(1)}, idle in transaction > 60 s: {column(2)}"
if dur >= CONNECTIONS_MIN_S:
    first, final = conns(t0, t0 + 3600), conns(last - 3600, last + 1)
    ok = ok and final <= first + 5
    detail += f", median {first:.0f} -> {final:.0f}"
check("6. DB connections", ok, detail)

codes = collections.Counter(a[3] for a in api)
latency = sorted(float(a[4]) for a in api)
success = 100 * sum(v for k, v in codes.items() if k[0] == "2") / len(api)
p95 = latency[int(0.95 * len(latency))]
check("7. API", success >= 99.5 and p95 < 2 and not any(k[0] == "5" for k in codes),
      f"{success:.3f} % 2xx, p95 {p95:.3f} s, {dict(codes)}")

created = {p[0].strip(): int(p[1]) for p in (line.split("|") for line in read("schedule.psv"))}
window = end - 60 - t0
short = [f"{d} {created.get(d, 0)}/{window // (m * 60)}" for d, m in PERIODS.items()
         if created.get(d, 0) < math.ceil(0.98 * (window // (m * 60)))]
if not created.get("soak_consumer"):
    short.append("soak_consumer had no successful run")
check("8. scheduled runs >= 98 %, asset consumer ran", not short, ", ".join(short))

print("| criterion | result | detail |\n| --- | --- | --- |")
for row in results:
    print("| " + " | ".join(row).replace("\n", " ") + " |")
if errors:
    print("\nMost common log lines:\n")
    common = collections.Counter(re.sub(r"[0-9a-f-]{8,}|\d+", "N", line.split(" ", 1)[1])[:200] for line in errors)
    for line, count in common.most_common(15):
        print(f"    {count} {line}")
sys.exit(any(r[1] == "FAIL" for r in results))
