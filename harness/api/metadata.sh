#!/usr/bin/env bash
# F2 metadata snapshot/path proof: plugin/provider freshness across an install + restart, plus
# latency and child-process counts for repeated `/plugins`, `/providers`,
# `/ui/connections/hook_meta` and stored connection-test requests, new Rust path vs the
# `RUST_API_METADATA_REFERENCE=1` per-request reference child.
#
# Starts its own PostgreSQL and 3.4.1 reference api-server with the repo scripts and a plugins
# directory bind-mounted, then the Rust front door against the same metadata DB. Needs
# `cargo build -p airflow-api-server --bin run-original-stack` first.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

NET=airflow-metadata
PG_PORT="${METADATA_PG_PORT:-18978}"
REF_PORT="${METADATA_REF_PORT:-18976}"
RUST_PORT="${METADATA_RUST_PORT:-18977}"
REF="http://localhost:$REF_PORT"
RUST="http://localhost:$RUST_PORT"
REQUESTS="${METADATA_BENCH_REQUESTS:-5}"
mkdir -p target
TMP="$(mktemp -d "$PWD/target/f2-metadata.XXXXXX")"
FRONT=""

stop_front() { [ -z "$FRONT" ] || { kill "$FRONT" && wait "$FRONT"; } 2>/dev/null || true; FRONT=""; }
cleanup() {
  stop_front
  docker rm -f "$NET-api" "$NET-pg" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
  rm -rf "$TMP"
}
trap cleanup EXIT

wait_for() {
  for _ in $(seq 1 180); do
    curl -sf -o /dev/null -m 2 "$1/api/v2/version" >/dev/null 2>&1 && return
    sleep 1
  done
  echo "$1 did not become healthy" >&2
  docker logs --tail 30 "$NET-api" >&2 || true
  cat "$TMP"/front-*.log >&2 || true
  exit 1
}

mkdir -p "$TMP/plugins"
cat > "$TMP/plugins/fresh_a.py" <<'PY'
from airflow.plugins_manager import AirflowPlugin


class FreshAPlugin(AirflowPlugin):
    name = "fresh_a_plugin"
PY
chmod -R a+rX "$TMP/plugins"

docker network create "$NET" >/dev/null
docker run -d --name "$NET-pg" --network "$NET" -p "127.0.0.1:$PG_PORT:5432" \
  -e POSTGRES_USER=airflow -e POSTGRES_PASSWORD=airflow -e POSTGRES_DB=airflow postgres:16 >/dev/null
until docker exec "$NET-pg" pg_isready -h 127.0.0.1 -U airflow >/dev/null 2>&1; do sleep 1; done

JWT="metadata-harness-secret-metadata-harness-secret-123456"
FERNET="MDEyMzQ1Njc4OTAxMjM0NTY3ODkwMTIzNDU2Nzg5MDE="
start_reference() {
  docker run -d --name "$NET-api" --network "$NET" -p "127.0.0.1:$REF_PORT:8080" \
    -e AIRFLOW__CORE__TEST_CONNECTION=Enabled \
    -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
    -e AIRFLOW__CORE__MULTI_TEAM=False \
    -e AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager \
    -e AIRFLOW__CORE__FERNET_KEY="$FERNET" \
    -e AIRFLOW__API__SECRET_KEY=metadata-harness \
    -e AIRFLOW__API_AUTH__JWT_SECRET="$JWT" \
    -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://airflow:airflow@$NET-pg/airflow" \
    -e PYTHONDONTWRITEBYTECODE=1 \
    -v "$PWD/scripts:/opt/airflow/scripts:ro" \
    -v "$TMP/plugins:/opt/airflow/plugins:ro" \
    --entrypoint bash "${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.1}" -c \
    'airflow db migrate && (airflow users create --username root --firstname Root --lastname Admin --email root@example.com --role Admin --password rootpw || true) && exec airflow api-server --workers 1' >/dev/null
  wait_for "$REF"
}

start_reference
docker exec -i "$NET-pg" psql -U airflow -d airflow -X -q -v ON_ERROR_STOP=1 >/dev/null <<'SQL'
insert into connection (id, conn_id, conn_type, description, host, password, extra,
                        is_encrypted, is_extra_encrypted) values
  (980001, 'stored_fs', 'fs', 'Stored fs', null, null, '{"path":"/"}', false, false);
SQL

login() {
  curl -sS -H 'Content-Type: application/json' \
    -d '{"username":"root","password":"rootpw"}' "$REF/auth/token" |
    python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])'
}
TOKEN="$(login)"

CHILD="docker exec -i $NET-api sh -c 'echo x >> /tmp/metadata-spawns; exec python3.13 /opt/airflow/scripts/metadata_child.py'"
COMMON_ENV=(
  "PORT=$RUST_PORT"
  "AIRFLOW__CORE__TEST_CONNECTION=Enabled"
  "AIRFLOW__CORE__LOAD_EXAMPLES=False"
  "AIRFLOW__CORE__MULTI_TEAM=False"
  "AIRFLOW__CORE__FERNET_KEY=$FERNET"
  "AIRFLOW__API_AUTH__JWT_SECRET=$JWT"
  "AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager"
  "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:airflow@localhost:$PG_PORT/airflow"
  "RUST_API_METADATA_CHILD=$CHILD"
  "RUST_FALLBACK_LOG=$TMP/fallback"
  "RUST_ORIGINAL_COMMAND=python3 scripts/port-forward.py {port} 127.0.0.1 $REF_PORT"
)
start_front() {
  local mode="$1" reference="$2"
  stop_front
  env "${COMMON_ENV[@]}" RUST_API_METADATA_REFERENCE="$reference" \
    target/debug/run-original-stack > "$TMP/front-$mode.log" 2>&1 &
  FRONT=$!
  wait_for "$RUST"
}

call_json() {
  local base="$1" token="$2" path="$3"
  curl -sS -H "Authorization: Bearer $token" "$base$path"
}

start_front new 0
curl -sS -H "Authorization: Bearer $TOKEN" "$RUST/api/v2/plugins" > "$TMP/initial.json"
python3 - "$TMP/initial.json" <<'PY'
import json, sys
data = json.load(open(sys.argv[1]))
names = [plugin["name"] for plugin in data["plugins"]]
assert "fresh_a_plugin" in names, names
assert "fresh_b_plugin" not in names, names
PY

# Install a plugin file and a provider distribution into the running reference container.
cat > "$TMP/plugins/fresh_b.py" <<'PY'
from airflow.plugins_manager import AirflowPlugin


class FreshBPlugin(AirflowPlugin):
    name = "fresh_b_plugin"
PY
docker exec "$NET-api" sh -c '
site=$(python3.13 -c "import airflow, os; print(os.path.dirname(os.path.dirname(airflow.__file__)))")
cat > "$site/fresh_provider.py" <<"PY"
def get_provider_info():
    return {
        "package-name": "apache-airflow-providers-fresh",
        "name": "Fresh",
        "description": "Fresh `Test` <https://example.com>__ provider.",
        "versions": ["1.0.0"],
    }
PY
dir="$site/apache_airflow_providers_fresh-1.0.0.dist-info"
mkdir -p "$dir"
printf "Metadata-Version: 2.1\nName: apache-airflow-providers-fresh\nVersion: 1.0.0\nProject-URL: Documentation, https://example.com/fresh\n" > "$dir/METADATA"
printf "[apache_airflow_provider]\nmetadata = fresh_provider:get_provider_info\n" > "$dir/entry_points.txt"
'
# A running server keeps its snapshot (like Airflow's process-lifetime plugin/provider load).
call_json "$RUST" "$TOKEN" /api/v2/plugins > "$TMP/before-restart.json"
call_json "$RUST" "$TOKEN" /api/v2/providers > "$TMP/before-restart-providers.json"
python3 - "$TMP/before-restart.json" "$TMP/before-restart-providers.json" <<'PY'
import json, sys
plugins = [p["name"] for p in json.load(open(sys.argv[1]))["plugins"]]
providers = [p["package_name"] for p in json.load(open(sys.argv[2]))["providers"]]
assert "fresh_b_plugin" not in plugins, plugins
assert "apache-airflow-providers-fresh" not in providers, providers
PY

# Restart both the reference api-server and the Rust front door: the new snapshot includes both.
docker restart "$NET-api" >/dev/null
wait_for "$REF"
start_front new 0
TOKEN="$(login)"
call_json "$RUST" "$TOKEN" /api/v2/plugins > "$TMP/after-restart.json"
call_json "$RUST" "$TOKEN" /api/v2/providers > "$TMP/after-restart-providers.json"
call_json "$REF" "$TOKEN" /api/v2/plugins > "$TMP/ref-after-restart.json"
call_json "$REF" "$TOKEN" /api/v2/providers > "$TMP/ref-after-restart-providers.json"
python3 - "$TMP/after-restart.json" "$TMP/after-restart-providers.json" <<'PY'
import json, sys
plugins = [p["name"] for p in json.load(open(sys.argv[1]))["plugins"]]
providers = [p["package_name"] for p in json.load(open(sys.argv[2]))["providers"]]
assert "fresh_b_plugin" in plugins, plugins
assert "apache-airflow-providers-fresh" in providers, providers
PY
cmp "$TMP/after-restart.json" "$TMP/ref-after-restart.json"
cmp "$TMP/after-restart-providers.json" "$TMP/ref-after-restart-providers.json"
echo "metadata freshness: fresh_a/fresh_b plugin and fresh provider after install + restart, identical to 3.4.1"

spawn_count() {
  docker exec "$NET-api" sh -c 'if [ -f /tmp/metadata-spawns ]; then wc -l < /tmp/metadata-spawns; else echo 0; fi' | tr -d ' '
}

benchmark() {
  local mode="$1"
  local base="$RUST"
  curl -sS -H "Authorization: Bearer $TOKEN" "$base/api/v2/plugins" >/dev/null
  local rss children
  rss="$(ps -o rss= -p "$FRONT" | tr -d ' ')"
  children="$(docker exec "$NET-api" sh -c "ps -eo args | grep '[m]etadata_child.py' | wc -l" | tr -d ' ')"
  echo "$mode idle api_server_rss_kb=$rss metadata_children=$children"
  bench_one() {
    local label="$1" method="$2" path="$3" body="$4"
    local before after
    before="$(spawn_count)"
    : > "$TMP/times-$mode-$label"
    local args=(-sS -o /dev/null -w '%{http_code} %{time_total}\n' -X "$method" -H "Authorization: Bearer $TOKEN")
    [ -z "$body" ] || args+=(-H 'Content-Type: application/json' -d "$body")
    for _ in $(seq 1 "$REQUESTS"); do
      curl "${args[@]}" "$base$path" >> "$TMP/times-$mode-$label"
    done
    after="$(spawn_count)"
    python3 - "$mode" "$label" "$((after - before))" "$TMP/times-$mode-$label" <<'PY'
import statistics, sys
mode, label, spawns, path = sys.argv[1:5]
rows = [line.split() for line in open(path) if line.strip()]
assert all(code == "200" for code, _ in rows), rows
times = sorted(float(seconds) * 1000 for _, seconds in rows)
print(f"{mode:9} {label:10} p50={statistics.median(times):7.2f}ms mean={statistics.mean(times):7.2f}ms spawns={spawns}")
PY
  }
  docker exec "$NET-api" sh -c 'rm -f /tmp/metadata-spawns'
  bench_one plugins GET /api/v2/plugins ""
  bench_one providers GET /api/v2/providers ""
  bench_one hook_meta GET /ui/api/connections/hook_meta ""
  bench_one conn_test POST /api/v2/connections/test '{"connection_id":"stored_fs"}'
}

start_front new 0
benchmark new
start_front reference 1
benchmark reference
