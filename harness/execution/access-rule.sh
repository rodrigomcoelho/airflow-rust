#!/usr/bin/env bash
# EX-13/EX-14: the Execution API access rule (token errors, token types, self scopes, live-attempt
# admission) answers the same status and body as 3.4.1.
#
# Runs against the reference api-server (BASE) and the native front door (NATIVE), which serves
# the native Execution API and proxies the routes it does not implement.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

BASE="${1:-http://localhost:8080}"
NATIVE="${2:-http://localhost:18093}"
REST="$(cat .dev-token)"
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
AUDIENCE="${AIRFLOW__EXECUTION_API__JWT_AUDIENCE:-urn:airflow.apache.org:task}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
HEAD_VERSION="2026-12-01"
OLD_VERSION="2025-04-11"
LIVE_TI="00000000-0000-4000-8000-0000000000e1"
ARCHIVED_TI="00000000-0000-4000-8000-0000000000e2"
QUEUED_REF_TI="00000000-0000-4000-8000-0000000000e3"
QUEUED_NATIVE_TI="00000000-0000-4000-8000-0000000000e4"
CALLBACK_ID="00000000-0000-4000-8000-0000000000e5"
UNKNOWN_ID="00000000-0000-4000-8000-0000000000e6"
WATCHER_ID="00000000-0000-0000-0000-000000000000"
RUN="access_rule_run"
DAG="canary"
FALLBACK_LOG="$(mktemp)"
FRONT=""
FAILURES=0

psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }

mint() { # sub scope aud exp_offset [iat_offset]
  local sub="$1" scope="$2" aud="${3:-$AUDIENCE}" exp_offset="${4:-3600}" iat_offset="${5:-0}"
  local now exp iat header payload sig claims
  now=$(date +%s)
  exp=$((now + exp_offset))
  iat=$((now + iat_offset))
  header=$(printf '{"alg":"HS512","kid":"not-used","typ":"JWT"}' | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  claims="{\"sub\":\"$sub\",\"aud\":\"$aud\",\"jti\":\"$(uuidgen | tr -d -)\",\"iss\":\"airflow\",\"nbf\":$iat,\"exp\":$exp,\"iat\":$iat"
  [ -n "$scope" ] && claims="$claims,\"scope\":\"$scope\""
  claims="$claims}"
  payload=$(printf '%s' "$claims" | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  sig=$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha512 -hmac "$SECRET" -binary | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  printf '%s.%s.%s' "$header" "$payload" "$sig"
}

call() { # base method path token [body] [version]
  local base="$1" method="$2" path="$3" token="$4" body="${5:-}" version="${6:-}"
  local args=(-sS -X "$method" -H "Authorization: Bearer $token" -w '\n<<%{http_code}>>')
  [ -n "$version" ] && args+=(-H "airflow-api-version: $version")
  if [ -n "$body" ]; then
    args+=(-H 'Content-Type: application/json' -d "$body")
  fi
  curl "${args[@]}" "$base$path"
}

compare() { # label method path token [body] [version]
  local label="$1" reference native
  shift
  reference=$(call "$BASE" "$@")
  native=$(call "$NATIVE" "$@")
  if [ "$reference" != "$native" ]; then
    echo "$label: reference [$reference] != native [$native]" >&2
    FAILURES=$((FAILURES + 1))
  else
    echo "$label: $(echo "$reference" | tr '\n' ' ')"
  fi
}

compare_status() { # label method path token [body] [version]
  local label="$1" reference native
  shift
  reference=$(call "$BASE" "$@" | grep -o '<<[0-9]*>>')
  native=$(call "$NATIVE" "$@" | grep -o '<<[0-9]*>>')
  if [ "$reference" != "$native" ]; then
    echo "$label: reference $reference != native $native" >&2
    FAILURES=$((FAILURES + 1))
  else
    echo "$label: $reference"
  fi
}

# Every row a late write of the archived attempt could touch, as one string.
snapshot() {
  psql_q "
  select
    (select count(*) from xcom_v2 where task_instance_id = '$ARCHIVED_TI'::uuid)::text || '/' ||
    (select count(*) from rtif_v2 where task_instance_id = '$ARCHIVED_TI'::uuid)::text || '/' ||
    (select count(*) from hitl_detail where ti_id = '$ARCHIVED_TI'::uuid)::text || '/' ||
    (select count(*) from dag_run_note n join dag_run dr on dr.id = n.dag_run_id
      where dr.dag_id = '$DAG' and dr.run_id = '$RUN')::text || '/' ||
    (select count(*) from task_state_store where dag_id = '$DAG' and run_id = '$RUN')::text || '/' ||
    (select count(*) from asset_state_store)::text || '/' ||
    (select count(*) from dag_run where dag_id = '$DAG')::text || '/' ||
    (select count(*) from task_instance
      where id = '$ARCHIVED_TI'::uuid and rendered_map_index is not null)::text || '/' ||
    (select count(*) from task_instance
      where dag_id = '$DAG' and run_id = '$RUN' and state = 'skipped')::text
  "
}

# A write with the archived attempt's token must be rejected by the ORIGINAL with 410 and change
# nothing, on either side. The original's 410 is the proof that the case tests a late write and not
# some other error; the snapshot is the proof that nothing was written.
late() { # label method path body
  local label="$1" method="$2" path="$3" body="$4"
  local before after_reference after_native reference native
  before=$(snapshot)
  reference=$(call "$BASE" "$method" "$path" "$(mint "$ARCHIVED_TI" execution)" "$body" "$HEAD_VERSION")
  after_reference=$(snapshot)
  native=$(call "$NATIVE" "$method" "$path" "$(mint "$ARCHIVED_TI" execution)" "$body" "$HEAD_VERSION")
  after_native=$(snapshot)
  if [ "$before" != "$after_reference" ] || [ "$before" != "$after_native" ]; then
    echo "$label: a late write changed the database [$before] -> [$after_reference] / [$after_native]" >&2
    FAILURES=$((FAILURES + 1))
  fi
  case "$reference" in
    *'<<410>>'*) ;;
    *)
      echo "$label: the original did not reject the archived attempt: $reference" >&2
      FAILURES=$((FAILURES + 1))
      ;;
  esac
  if [ "$reference" != "$native" ]; then
    echo "$label: reference [$reference] != native [$native]" >&2
    FAILURES=$((FAILURES + 1))
  else
    echo "$label: $(echo "$reference" | tr '\n' ' ')"
  fi
}

sh scripts/db-reset.sh >/dev/null
for _ in $(seq 1 90); do
  [ "$(psql_q "select count(*) from dag where dag_id = '$DAG'")" = "1" ] && break
  sleep 2
done
[ "$(psql_q "select count(*) from dag where dag_id = '$DAG'")" = "1" ] || {
  echo "the reference stack did not parse $DAG" >&2; exit 1; }

# One run with a live attempt, an archived attempt and two queued attempts (one per side, since
# /run mutates them), plus a callback row for the callback exchange.
psql_q "
insert into dag_run (id, dag_id, run_id, run_type, run_after, state, logical_date, conf)
values (nextval('dag_run_id_seq'), '$DAG', '$RUN', 'manual', now(), 'running',
        '2026-11-19T00:00:00Z', '{}'::jsonb);
insert into task_instance (id, task_id, dag_id, run_id, try_number, max_tries, pool,
                           pool_slots, state, working_set, hostname, pid, start_date)
values ('$LIVE_TI'::uuid, 'live', '$DAG', '$RUN', 1, 0, 'default_pool', 1,
        'running', true, 'test', 42, now()),
       ('$ARCHIVED_TI'::uuid, 'archived', '$DAG', '$RUN', 1, 0, 'default_pool', 1,
        'running', null, 'test', 42, now()),
       ('$QUEUED_REF_TI'::uuid, 'queued_ref', '$DAG', '$RUN', 1, 0, 'default_pool', 1,
        'queued', true, null, null, now()),
       ('$QUEUED_NATIVE_TI'::uuid, 'queued_native', '$DAG', '$RUN', 1, 0, 'default_pool', 1,
        'queued', true, null, null, now());
insert into callback (id, type, fetch_method, data, state, priority_weight, created_at)
values ('$CALLBACK_ID'::uuid, 'executor', 'execute', '{}'::jsonb, 'queued', 1, now());
" >/dev/null

(PORT=18093 RUST_FALLBACK_LOG="$FALLBACK_LOG" \
  RUST_ORIGINAL_COMMAND="python3 scripts/port-forward.py {port} 127.0.0.1 8080" \
  sh scripts/run-rust-server.sh > /tmp/access-rule-front.log 2>&1) &
FRONT=$!
cleanup() {
  kill_own target/debug/run-original-stack
  if [ -n "$FRONT" ]; then kill "$FRONT" 2>/dev/null || true; fi
  wait 2>/dev/null || true
  rm -f "$FALLBACK_LOG"
}
trap cleanup EXIT
for _ in $(seq 1 60); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' "$NATIVE/execution/health" || true)
  [ "$code" = "200" ] && break
  sleep 1
done
[ "$code" = "200" ] || { echo "the front door did not answer /execution/health" >&2; tail -40 /tmp/access-rule-front.log >&2; exit 1; }

EXECUTION=$(mint "$LIVE_TI" execution)
NO_SCOPE=$(mint "$LIVE_TI" "")
WORKLOAD=$(mint "$LIVE_TI" workload)
CALLBACK=$(mint "$CALLBACK_ID" callback)
EXPIRED=$(mint "$LIVE_TI" execution "$AUDIENCE" -60 -7200)
WRONG_AUD=$(mint "$LIVE_TI" execution "not-the-audience")
FORGED="${EXECUTION%?????}AAAAA"
HEARTBEAT="/execution/task-instances/$LIVE_TI/heartbeat"
HITL="/execution/hitlDetails/$LIVE_TI"
XCOM="/execution/xcoms/$DAG/$RUN/live/key"
ASSET="/execution/store/asset/by-name/clear?name=nope"

# 401 and 403: the two bodies, and a token that is expired or for another audience.
compare "missing" PUT "$HEARTBEAT" "" '{"hostname":"h","pid":1}'
compare "forged" PUT "$HEARTBEAT" "$FORGED" '{"hostname":"h","pid":1}'
compare "expired" PUT "$HEARTBEAT" "$EXPIRED" '{"hostname":"h","pid":1}'
compare "wrong-audience" PUT "$HEARTBEAT" "$WRONG_AUD" '{"hostname":"h","pid":1}'
compare "valid" PUT "$HEARTBEAT" "$EXECUTION" '{"hostname":"test","pid":42}'
compare "no-scope" PUT "$HEARTBEAT" "$NO_SCOPE" '{"hostname":"test","pid":42}'

# Token types: workload only on /run; callback only on the callback route.
compare "workload-refused" PUT "$HEARTBEAT" "$WORKLOAD" '{"hostname":"h","pid":1}'
compare "callback-refused" PATCH "/execution/task-instances/$LIVE_TI/run" "$CALLBACK" '{}'
# /run mutates the attempt it starts, so each side gets its own queued one.
RUN_BODY="{\"state\":\"running\",\"hostname\":\"h\",\"unixname\":\"u\",\"pid\":1,\"start_date\":\"2026-11-19T00:00:00Z\"}"
run_ref=$(call "$BASE" PATCH "/execution/task-instances/$QUEUED_REF_TI/run" "$(mint "$QUEUED_REF_TI" workload)" "$RUN_BODY" | grep -o '<<[0-9]*>>')
run_native=$(call "$NATIVE" PATCH "/execution/task-instances/$QUEUED_NATIVE_TI/run" "$(mint "$QUEUED_NATIVE_TI" workload)" "$RUN_BODY" | grep -o '<<[0-9]*>>')
if [ "$run_ref" != "$run_native" ] || [ "$run_ref" != "<<200>>" ]; then
  echo "workload-accepted: reference $run_ref != native $run_native" >&2
  FAILURES=$((FAILURES + 1))
else
  echo "workload-accepted: $run_ref"
fi

# Self scope: the subject must be the id in the path.
compare "self-mismatch" GET "$HITL" "$(mint "$UNKNOWN_ID" execution)"
compare "self-match" GET "$HITL" "$EXECUTION"

# Live admission: archived 410, unknown 404, callback exchange accepted, old version not checked.
compare "archived" POST "$XCOM" "$(mint "$ARCHIVED_TI" execution)" '{"value":"v"}' "$HEAD_VERSION"
compare "unknown" POST "$XCOM" "$(mint "$UNKNOWN_ID" execution)" '{"value":"v"}' "$HEAD_VERSION"
# What the callback route exchanges its token for: an execution token whose subject is the
# callback row id, accepted on routes without a task instance in the path.
compare "callback-exchange" POST "/execution/dag-runs/no_such_dag/callback_run" "$(mint "$CALLBACK_ID" execution)" '{}' "$HEAD_VERSION"
compare "callback-without-row" POST "/execution/dag-runs/no_such_dag/callback_run" "$(mint "$UNKNOWN_ID" execution)" '{}' "$HEAD_VERSION"
# The state route checks the attempt itself in both versions: 404 before 2026-10-30, 410 after.
compare "old-version-archived" PATCH "/execution/task-instances/$ARCHIVED_TI/state" "$(mint "$ARCHIVED_TI" execution)" \
  '{"state":"success","end_date":"2026-11-19T12:00:00Z","task_outlets":[],"outlet_events":[]}' "$OLD_VERSION"
compare "head-version-archived" PATCH "/execution/task-instances/$ARCHIVED_TI/state" "$(mint "$ARCHIVED_TI" execution)" \
  '{"state":"success","end_date":"2026-11-19T12:00:00Z","task_outlets":[],"outlet_events":[]}' "$HEAD_VERSION"
compare "watcher-exempt" DELETE "$ASSET" "$(mint "$WATCHER_ID" execution)" '' "$HEAD_VERSION"
compare "watcher-not-exempt" DELETE "$ASSET" "$(mint "$UNKNOWN_ID" execution)" '' "$HEAD_VERSION"

# Non-task writers: variables accept any valid token, even one with no attempt row.
compare "variable-non-ti" PUT "/execution/variables/access_rule_key" "$(mint "$UNKNOWN_ID" execution)" '{"val":"v"}' "$HEAD_VERSION"

# Late writes: every route that could change XCom, HITL, rtif, note, trigger or asset state is
# refused for the archived attempt, and the rows stay as they were.
late "late-xcom-set" POST "/execution/xcoms/$DAG/$RUN/archived/key" '{"value":"v"}'
late "late-xcom-delete" DELETE "/execution/xcoms/$DAG/$RUN/archived/key" ''
late "late-rtif" PUT "/execution/task-instances/$ARCHIVED_TI/rtif" '{"k":"v"}'
late "late-note" PATCH "/execution/task-instances/$ARCHIVED_TI/dag-run-note" '{"note":"late"}'
late "late-trigger" POST "/execution/dag-runs/$DAG/late_run_archived" '{}'
late "late-hitl-create" POST "/execution/hitlDetails/$ARCHIVED_TI" \
  "{\"ti_id\":\"$ARCHIVED_TI\",\"options\":[\"yes\"],\"subject\":\"late\",\"params\":{}}"
late "late-hitl-respond" PATCH "/execution/hitlDetails/$ARCHIVED_TI" \
  "{\"ti_id\":\"$ARCHIVED_TI\",\"chosen_options\":[\"yes\"],\"params_input\":{}}"
late "late-asset-put" PUT "/execution/store/asset/by-name/value?name=nope&key=late" '{"value":1}'
late "late-asset-clear" DELETE "/execution/store/asset/by-name/clear?name=nope" ''
late "late-store-put" PUT "/execution/store/ti/$ARCHIVED_TI/late" '{"value":1}'
late "late-store-delete" DELETE "/execution/store/ti/$ARCHIVED_TI/late" ''
late "late-skip-downstream" PATCH "/execution/task-instances/$ARCHIVED_TI/skip-downstream" '{"tasks":["live"]}'
late "late-rendered-map-index" PATCH "/execution/task-instances/$ARCHIVED_TI/rendered-map-index" '"0"'

# Unknown ids and missing fields: the same error, not a 410.
compare "unknown-rtif" PUT "/execution/task-instances/$UNKNOWN_ID/rtif" "$(mint "$UNKNOWN_ID" execution)" '{"k":"v"}' "$HEAD_VERSION"
compare "unknown-store" PUT "/execution/store/ti/$UNKNOWN_ID/key" "$(mint "$UNKNOWN_ID" execution)" '{"value":1}' "$HEAD_VERSION"
compare "unknown-note" PATCH "/execution/task-instances/$UNKNOWN_ID/dag-run-note" "$(mint "$UNKNOWN_ID" execution)" '{"note":"n"}' "$HEAD_VERSION"
compare_status "missing-heartbeat-field" PUT "$HEARTBEAT" "$EXECUTION" '{"hostname":"test"}'
compare_status "missing-xcom-body" POST "$XCOM" "$EXECUTION" 'not-json'
compare_status "missing-note-field" PATCH "/execution/task-instances/$LIVE_TI/dag-run-note" "$EXECUTION" '{}'
compare "missing-state-field" PATCH "/execution/task-instances/$LIVE_TI/state" "$EXECUTION" '{}'
compare "null-state" PATCH "/execution/task-instances/$LIVE_TI/state" "$EXECUTION" '{"state":null}'
compare "unknown-state" PATCH "/execution/task-instances/$LIVE_TI/state" "$EXECUTION" '{"state":"nope"}'
compare "running-state" PATCH "/execution/task-instances/$LIVE_TI/state" "$EXECUTION" '{"state":"running"}'

# Before 2026-10-30 there is no automatic admission: the endpoint answers for itself, so these
# must not become 410. They run last: one of them may write for an archived attempt.
MID_VERSION="2026-06-30"
compare "old-version-xcom" POST "/execution/xcoms/$DAG/$RUN/archived/key" "$(mint "$ARCHIVED_TI" execution)" '{"value":"v"}' "$MID_VERSION"
compare "old-version-rtif" PUT "/execution/task-instances/$ARCHIVED_TI/rtif" "$(mint "$ARCHIVED_TI" execution)" '{"k":"v"}' "$MID_VERSION"
compare "old-version-store" PUT "/execution/store/ti/$ARCHIVED_TI/old" "$(mint "$ARCHIVED_TI" execution)" '{"value":1}' "$MID_VERSION"

# A proxied route is still the original's: a callback token reaches the Python handler (404 for
# the missing callback), it is not refused by the native rule.
compare_status "proxied-callback" PATCH "/execution/callbacks/$UNKNOWN_ID/run" "$(mint "$UNKNOWN_ID" callback)" ''

if grep -q ' /execution/' "$FALLBACK_LOG"; then
  # Only the routes we do not serve may reach the proxy.
  if grep -E ' /execution/(task-instances|variables|store/ti|store/asset|hitlDetails|xcoms|dag-runs)/' "$FALLBACK_LOG"; then
    echo "a native route reached the Python fallback" >&2
    FAILURES=$((FAILURES + 1))
  fi
fi

if [ "$FAILURES" -ne 0 ]; then
  echo "access rule: $FAILURES difference(s)" >&2
  exit 1
fi
echo "ACCESS RULE MATCHES"
