#!/usr/bin/env bash
# E10: the task state store. A value written by one side is read by the other, the scope is the
# attempt, and deletion/clear behave like the reference.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

BASE="${1:-http://localhost:8080}"
NATIVE="${2:-http://localhost:18093}"
REST="$(cat .dev-token)"
SECRET="${AIRFLOW__API_AUTH__JWT_SECRET:-rust-airflow-dev-jwt-secret-1f4b8c2e}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"

psql_q() {
  $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null
}
mint() {
  local sub="$1" now exp header payload sig
  now=$(date +%s)
  exp=$((now + 3600))
  header=$(printf '{"alg":"HS512","kid":"not-used","typ":"JWT"}' | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  payload=$(printf '{"sub":"%s","scope":"execution","jti":"%s","iss":"airflow","aud":"urn:airflow.apache.org:task","nbf":%s,"exp":%s,"iat":%s}' \
    "$sub" "$(uuidgen | tr -d '-')" "$now" "$exp" "$now" | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  sig=$(printf '%s.%s' "$header" "$payload" | openssl dgst -sha512 -hmac "$SECRET" -binary | openssl base64 -A | tr '+/' '-_' | tr -d '=')
  printf '%s.%s.%s' "$header" "$payload" "$sig"
}
request() {
  local base="$1" token="$2" method="$3" path="$4" body="${5:-}" version="${6:-}"
  local -a headers=(-H "Authorization: Bearer $token")
  if [ -n "$version" ]; then
    headers+=(-H "Airflow-API-Version: $version")
  fi
  if [ -n "$body" ]; then
    curl -sS -X "$method" "${headers[@]}" -H 'Content-Type: application/json' \
      -d "$body" -w '\n<<%{http_code}>>\n' "$base$path"
  else
    curl -sS -X "$method" "${headers[@]}" -w '\n<<%{http_code}>>\n' "$base$path"
  fi
}

sh scripts/db-reset.sh >/dev/null
pkill -f airflow-execution 2>/dev/null || true
(sh scripts/run-rust-execution.sh > /tmp/state-execution.log 2>&1 &)
for _ in $(seq 1 30); do
  curl -s -o /dev/null -m 1 http://localhost:18093/execution/health && break
  sleep 1
done

curl -sS -o /dev/null -X POST -H "Authorization: Bearer $REST" -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"state_1","logical_date":"2026-11-19T00:00:00Z"}' \
  "$BASE/api/v2/dags/canary/dagRuns"
for _ in $(seq 1 60); do
  [ "$(psql_q "select count(*) from task_instance where dag_id='canary' and run_id='state_1' and working_set")" -ge 5 ] && break
  sleep 1
done
$COMPOSE stop airflow-scheduler airflow-worker >/dev/null
TI=$(psql_q "select id from task_instance where dag_id='canary' and run_id='state_1' and task_id='bash' and working_set")
OTHER=$(psql_q "select id from task_instance where dag_id='canary' and run_id='state_1' and task_id='produce' and working_set")
TOKEN=$(mint "$TI")
OTHER_TOKEN=$(mint "$OTHER")

fail=0
check() {
  [ "$1" = "$2" ] || { echo "MISMATCH $3: expected [$2], got [$1]" >&2; fail=1; }
}
code() { grep -o '<<[0-9]*>>' | tr -d '<>'; }
body_of() { grep -v '^<<[0-9]*>>$' | tr -d '\n'; }

check "$(request "$BASE" "$TOKEN" PUT "/execution/store/ti/$TI/progress" '{"value":{"step":1,"items":[1,2]},"expires_at":null}' | code)" "204" "reference PUT"
check "$(request "$NATIVE" "$TOKEN" GET "/execution/store/ti/$TI/progress")" \
  '{"value":{"step":1,"items":[1,2]}}
<<200>>' "native reads the reference write"
check "$(psql_q "select value from task_state_store where task_id='bash' and key='progress'")" \
  '{"step": 1, "items": [1, 2]}' "stored text is json.dumps"
check "$(request "$NATIVE" "$OTHER_TOKEN" GET "/execution/store/ti/$TI/progress" | code)" "403" "ti:self"
check "$(request "$NATIVE" "$TOKEN" GET "/execution/store/ti/$OTHER/progress" | code)" "403" "ti:self on another path"
check "$(request "$NATIVE" "$OTHER_TOKEN" GET "/execution/store/ti/$OTHER/progress" | code)" "404" "another attempt's scope"

check "$(request "$NATIVE" "$TOKEN" PUT "/execution/store/ti/$TI/other" '{"value":"text","expires_at":"2030-01-01T00:00:00Z"}' | code)" "204" "native PUT"
check "$(request "$BASE" "$TOKEN" GET "/execution/store/ti/$TI/other")" \
  '{"value":"text"}
<<200>>' "reference reads the native write"
check "$(psql_q "select expires_at is not null from task_state_store where task_id='bash' and key='other'")" "t" "expires_at stored"

check "$(request "$NATIVE" "$TOKEN" GET "/execution/store/ti/$TI/missing")" \
  '{"detail":{"reason":"not_found","message":"Task state store key '"'"'missing'"'"' not found"}}
<<404>>' "missing key"
check "$(request "$BASE" "$TOKEN" GET "/execution/store/ti/$TI/missing")" \
  '{"detail":{"reason":"not_found","message":"Task state store key '"'"'missing'"'"' not found"}}
<<404>>' "missing key on the reference"

check "$(request "$NATIVE" "$TOKEN" DELETE "/execution/store/ti/$TI/progress" | code)" "204" "native DELETE"
check "$(request "$BASE" "$TOKEN" GET "/execution/store/ti/$TI/progress" | code)" "404" "reference sees the delete"
check "$(request "$BASE" "$TOKEN" DELETE "/execution/store/ti/$TI" | code)" "204" "reference clear"
check "$(request "$NATIVE" "$TOKEN" GET "/execution/store/ti/$TI/other" | code)" "404" "native sees the clear"
check "$(request "$BASE" "$TOKEN" PUT "/execution/store/ti/$TI/versioned" '{"value":1}' 2026-06-30 | code)" "204" "reference old-version PUT"
check "$(request "$NATIVE" "$TOKEN" PUT "/execution/store/ti/$TI/versioned" '{"value":1}' 2026-06-30 | code)" "204" "native old-version PUT"
check "$(request "$BASE" "$TOKEN" PUT "/execution/store/ti/$TI/versioned" '{"value":1}' 2026-10-30 | code)" "204" "reference 2026-10-30 PUT"
check "$(request "$NATIVE" "$TOKEN" PUT "/execution/store/ti/$TI/versioned" '{"value":1}' 2026-10-30 | code)" "204" "native 2026-10-30 PUT"

# A DagRun that disappears during a task write: `/run` returns the reference's 404 and rolls
# back the trigger's deletion and the TI update.
psql_q "update task_instance
           set state='queued', hostname='', unixname='', pid=null, start_date=null,
               end_date=null, next_method=null, next_kwargs=null, working_set=true
         where id='$TI'::uuid" >/dev/null
psql_q "alter table task_instance drop constraint task_instance_dag_run_fkey" >/dev/null
psql_q "create or replace function harness_delete_dag_run() returns trigger language plpgsql as \$\$
        begin
          if NEW.id = '$TI'::uuid then
            delete from dag_run where dag_id = NEW.dag_id and run_id = NEW.run_id;
          end if;
          return NEW;
        end \$\$" >/dev/null
psql_q "create trigger harness_delete_dag_run before update on task_instance
        for each row execute function harness_delete_dag_run()" >/dev/null
RUN_BODY='{"state":"running","hostname":"h","unixname":"u","pid":123,"start_date":"2026-11-19T00:00:00Z"}'
RUN_MISSING='{"detail":{"reason":"not_found","message":"DagRun with dag_id=canary and run_id=state_1 not found"}}
<<404>>'
check "$(request "$BASE" "$TOKEN" PATCH "/execution/task-instances/$TI/run" "$RUN_BODY")" "$RUN_MISSING" "reference /run missing DagRun"
check "$(psql_q "select state from task_instance where id='$TI'::uuid")" "queued" "reference /run rolled back"
check "$(request "$NATIVE" "$TOKEN" PATCH "/execution/task-instances/$TI/run" "$RUN_BODY")" "$RUN_MISSING" "native /run missing DagRun"
check "$(psql_q "select state from task_instance where id='$TI'::uuid")" "queued" "native /run rolled back"
check "$(psql_q "select count(*) from dag_run where run_id='state_1'")" "1" "dag run restored after /run"
psql_q "drop trigger harness_delete_dag_run on task_instance" >/dev/null
psql_q "drop function harness_delete_dag_run()" >/dev/null

# With the FK out of the way, an orphan attempt still has the reference scope behavior: the
# eager DagRun join makes every verb answer the task-instance 404 before touching the store.
psql_q "delete from dag_run where dag_id='canary' and run_id='state_1'" >/dev/null
ORPHAN_MISSING='{"detail":{"reason":"not_found","message":"Task instance '"$TI"' not found"}}
<<404>>'
check "$(request "$BASE" "$TOKEN" PUT "/execution/store/ti/$TI/after_run" '{"value":1}')" "$ORPHAN_MISSING" "reference orphan PUT"
check "$(request "$NATIVE" "$TOKEN" PUT "/execution/store/ti/$TI/after_run" '{"value":1}')" "$ORPHAN_MISSING" "native orphan PUT"
check "$(request "$BASE" "$TOKEN" GET "/execution/store/ti/$TI/after_run")" "$ORPHAN_MISSING" "reference orphan GET"
check "$(request "$NATIVE" "$TOKEN" GET "/execution/store/ti/$TI/after_run")" "$ORPHAN_MISSING" "native orphan GET"
check "$(request "$BASE" "$TOKEN" DELETE "/execution/store/ti/$TI/after_run" | code)" "404" "reference orphan DELETE key"
check "$(request "$NATIVE" "$TOKEN" DELETE "/execution/store/ti/$TI/after_run" | code)" "404" "native orphan DELETE key"
check "$(request "$BASE" "$TOKEN" DELETE "/execution/store/ti/$TI" | code)" "404" "reference orphan clear"
check "$(request "$NATIVE" "$TOKEN" DELETE "/execution/store/ti/$TI" | code)" "404" "native orphan clear"
psql_q "delete from task_instance where dag_id='canary' and run_id='state_1'" >/dev/null
psql_q "alter table task_instance add constraint task_instance_dag_run_fkey
        foreign key (dag_id, run_id) references dag_run(dag_id, run_id) on delete cascade" >/dev/null

pkill -f airflow-execution 2>/dev/null || true
$COMPOSE start airflow-scheduler airflow-worker >/dev/null 2>&1 || true
[ "$fail" = "0" ] && echo "STATE STORE MATCHES"
exit "$fail"
