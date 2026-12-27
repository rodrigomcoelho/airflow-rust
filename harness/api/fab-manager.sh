#!/usr/bin/env bash
# The FAB auth manager API (`/auth/fab/v1` users, roles, permissions) and `POST /auth/token/cli`: the
# same requests against the original and the Rust front door, each over a freshly reset database;
# statuses, bodies and the rows left behind must match.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."
. harness/lib/host-env.sh
. harness/lib/own-processes.sh

COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
export FALLBACK_LOG=/tmp/fab-manager-fallback.log
OUT="$(mktemp -d)"
rm -f "$FALLBACK_LOG"
kill_own target/debug/run-original-stack
docker rm -f reference-child >/dev/null 2>&1 || true
trap 'kill_own target/debug/run-original-stack; docker rm -f reference-child >/dev/null 2>&1; rm -rf "$OUT"; sh scripts/db-reset.sh >/dev/null' EXIT
# The original behind the front door is a second api-server started by it, as in the image, so it
# gets the environment the front door gives its child.
export RUST_ORIGINAL_COMMAND="sh harness/lib/reference-child.sh {port}"
# A configured cache lifetime, shown by the configuration API of the original: turning its cache off
# must not change what it says.
export AIRFLOW__FAB__CACHE_TTL=45 AIRFLOW__API__EXPOSE_CONFIG=True
(PORT=18080 RUST_FALLBACK_LOG="$FALLBACK_LOG" sh scripts/run-rust-server.sh > /tmp/fab-manager-front.log 2>&1 &)
for _ in $(seq 1 90); do
  code=$(curl -s -o /dev/null -m 1 -w '%{http_code}' http://localhost:18080/api/v2/version || true)
  [ "$code" = "200" ] && break
  sleep 2
done
[ "$code" = "200" ] || { echo "the front door did not become healthy" >&2; exit 1; }

rows() {
  psql_q "select username, first_name, last_name, email, active, token_generation, password is null,
                 login_count, fail_login_count, created_on is null, changed_on > created_on,
                 created_by_fk, changed_by_fk from ab_user order by username"
  psql_q "select u.username, r.name from ab_user_role ur join ab_user u on u.id = ur.user_id
            join ab_role r on r.id = ur.role_id order by 1, 2"
  psql_q "select name from ab_role order by name"
  psql_q "select r.name, p.name, vm.name from ab_permission_view_role pvr
            join ab_role r on r.id = pvr.role_id
            join ab_permission_view pv on pv.id = pvr.permission_view_id
            join ab_permission p on p.id = pv.permission_id
            join ab_view_menu vm on vm.id = pv.view_menu_id order by 1, 2, 3"
  psql_q "select count(*) from ab_permission_view"
}

# The second api-server takes a while to answer behind its published port.
for _ in $(seq 1 90); do
  code=$(curl -s -o /dev/null -m 5 -w '%{http_code}' http://localhost:18080/ui/config || true)
  [ "$code" = "401" ] && break
  sleep 2
done
[ "$code" = "401" ] || { echo "the original behind the front door did not answer" >&2; exit 1; }
rm -f "$FALLBACK_LOG"

for path in "config?section=fab" "config/section/fab/option/cache_ttl"; do
  curl -sSf -H "Authorization: Bearer $(curl -sSf -H 'Content-Type: application/json' \
    -d '{"username":"airflow","password":"airflow"}' http://localhost:18080/auth/token |
    python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')" \
    "http://localhost:18080/api/v2/$path" | python3 -c '
import json, sys
options = json.load(sys.stdin)["sections"][0]["options"]
assert [o["value"] for o in options if o["key"] == "cache_ttl"] == ["45"], options'
  echo "$path: cache_ttl 45"
done
grep -q '/api/v2/config?section=fab' "$FALLBACK_LOG"
rm -f "$FALLBACK_LOG"

run() {
  sh scripts/db-reset.sh >/dev/null
  BASE="$1" python3 - > "$2" <<'PY'
import json, os, re, urllib.error, urllib.request

BASE = os.environ["BASE"]

def send(method, path, body=None, token=None, content_type="application/json"):
    headers = {"Content-Type": content_type} if content_type else {}
    if token:
        headers["Authorization"] = "Bearer " + token
    data = body if isinstance(body, bytes) or body is None else json.dumps(body).encode()
    request = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            status, raw, kind = response.status, response.read(), response.headers["content-type"]
    except urllib.error.HTTPError as error:
        status, raw, kind = error.code, error.read(), error.headers["content-type"]
    try:
        return status, kind, json.loads(raw)
    except ValueError:
        return status, kind, raw.decode()

def normal(value):
    """Timestamps are of the run; the order of a user's roles and of a role's permissions is the database's."""
    if isinstance(value, dict):
        out = {key: normal(item) for key, item in value.items()}
        if "name" in out and isinstance(out.get("actions"), list):
            out["actions"] = sorted(out["actions"], key=json.dumps)
        if "username" in out and isinstance(out.get("roles"), list):
            out["roles"] = sorted(out["roles"], key=json.dumps)
        if "access_token" in out:
            out["access_token"] = "<token>"
        return out
    if isinstance(value, list):
        return [normal(item) for item in value]
    if isinstance(value, str):
        return re.sub(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d{6})?", "<time>", value)
    return value

def case(method, path, body=None, auth="admin", **kwargs):
    token = tokens.get(auth, auth)
    status, kind, answer = send(method, "/auth" + path, body, token, **kwargs)
    shown = body.decode() if isinstance(body, bytes) else json.dumps(body)
    print(method, path, shown, auth, "->", status, kind, json.dumps(normal(answer)))

def login(username, password, path="/token"):
    status, _, answer = send("POST", "/auth" + path, {"username": username, "password": password})
    return answer["access_token"] if status == 201 else None

tokens = {"admin": login("airflow", "airflow")}
assert tokens["admin"], "the admin cannot log in"
users, roles, permissions = "/fab/v1/users", "/fab/v1/roles", "/fab/v1/permissions"
bob = {"username": "bob", "email": "bob@x.org", "first_name": "B", "last_name": "O",
       "password": "pw", "roles": [{"name": "Viewer"}, {"name": "Viewer"}, {"name": "Op"}]}

# Authentication before validation; broken JSON before authentication.
for method, path in [("GET", users), ("POST", users), ("GET", roles), ("GET", permissions)]:
    case(method, path, {} if method == "POST" else None, auth=None)
    case(method, path, {} if method == "POST" else None, auth="bad")
case("POST", users, b"{", auth=None)

case("GET", users)
case("GET", users + "/AIRFLOW")
case("GET", users + "/nope")
for query in ["?order_by=-username", "?order_by=--email", "?order_by=password", "?order_by=bad&limit=-1&offset=-1",
              "?limit=x&offset=y", "?limit=0", "?limit=100000", "?limit=1&limit=0&offset=1.0"]:
    case("GET", users + query)

case("POST", users, bob)
case("POST", users, bob)
case("POST", users, dict(bob, username="BOB"))
case("POST", users, dict(bob, username="c"))
case("POST", users, dict(bob, username="c", email="c@x.org", roles=[{"name": "zz"}, {"name": "it's"}, {"name": "zz"}]))
case("POST", users, {"username": "n", "email": "n@x.org", "first_name": "N", "last_name": "R", "password": "pw"})
case("POST", users, {})
case("POST", users, {"username": "", "email": 1, "first_name": None, "password": 3, "extra": 1,
                     "roles": [{}, "x", {"name": 2, "z": 1}]})
for body in [[1], None, b"", b"{", b"x"]:
    case("POST", users, body)
case("POST", users, b"x", content_type="text/plain")

tokens["bob"] = login("bob", "pw")
case("GET", users, auth="bob")
case("GET", users + "?limit=x", auth="bob")
case("POST", users, {}, auth="bob")
case("GET", roles, auth="bob")

case("PATCH", users + "/nope", {})
case("PATCH", users + "/bob", {})
case("PATCH", users + "/bob", {"first_name": "Z", "roles": None})
case("PATCH", users + "/bob?update_mask=zz,roles", {})
case("PATCH", users + "/nope?update_mask=zz", {})
case("PATCH", users + "/bob?update_mask=email", {"first_name": "Y"})
case("PATCH", users + "/bob?update_mask=", {"first_name": "Y"})
for body in [{"email": "airflow@example.com"}, {"username": "AIRFLOW"}, {"username": "Bob"}, {"active": False},
             {"first_name": ""}, {"password": "n", "roles": [{"name": "nope"}]},
             {"roles": [{"name": "User"}], "password": "changed"}]:
    case("PATCH", users + "/bob", body)
# A new password ends the tokens issued under the old one.
case("GET", "/fab/v1/users/bob", auth="bob")
print("old password", login("bob", "pw") is not None, "new password", login("bob", "changed") is not None)
case("PATCH", users + "/bob", {"password": ""})
print("empty password", login("Bob", "") is not None, "previous", login("Bob", "changed") is not None)
case("PATCH", users + "/bob", {"roles": []})

case("GET", roles + "?limit=2")
case("GET", roles + "?order_by=-role_id&limit=1")
case("GET", roles + "?order_by=id")
case("GET", roles + "/Public")
case("GET", roles + "/public")
case("GET", permissions + "?limit=5")
case("GET", permissions + "?order_by=-id&limit=1")
case("GET", permissions + "?order_by=name")

read_jobs = {"action": {"name": "can_read"}, "resource": {"name": "Jobs"}}
read_dags = {"action": {"name": "can_read"}, "resource": {"name": "DAGs"}}
# A pair no role has: the permission row is created.
delete_jobs = {"action": {"name": "can_delete"}, "resource": {"name": "Jobs"}}
case("POST", roles, {})
case("POST", roles, {"name": "r1", "permissions": []})
case("POST", roles, {"name": "r1"})
case("POST", roles, {"name": "r2", "actions": [{"action": {"name": "zz"}, "resource": {"name": "DAGs"}}]})
case("POST", roles, {"name": "r2", "actions": [{"action": {"name": "can_read"}, "resource": {"name": "zz"}}]})
case("POST", roles, {"name": "r2", "actions": [read_jobs, read_dags, read_dags, delete_jobs]})
case("POST", roles, {"name": "r3", "actions": [{"action": {}}, 1, {"action": 1, "resource": {"name": 1}}]})
case("POST", roles, {"name": "r3", "actions": None})
case("POST", roles, {"name": "r3", "actions": [], "permissions": []})
case("POST", roles, {"name": "r3", "permissions": [1]})
case("PATCH", roles + "/r2", {})
case("PATCH", roles + "/r2", {"name": "r2"})
case("PATCH", roles + "/r2?update_mask=zz", {"name": "r2"})
case("PATCH", roles + "/r2?update_mask=name", {"name": "r2", "actions": []})
# Other attributes of the reference's model are accepted and select nothing.
case("PATCH", roles + "/r2?update_mask=json,model_fields_set,__class__,_iter", {"name": "other", "actions": []})
case("PATCH", roles + "/r2?update_mask=model_nope", {"name": "r2"})
case("PATCH", roles + "/r2?update_mask=actions", {"name": "other", "actions": [read_jobs, read_jobs]})
case("PATCH", roles + "/r2", {"name": "r1", "actions": []})
case("PATCH", roles + "/r2", {"name": "r4", "actions": [delete_jobs, read_dags]})
case("GET", roles + "/r4")
case("PATCH", roles + "/nope", {"name": "x"})
case("PATCH", users + "/bob", {"roles": [{"name": "r4"}, {"name": "r1"}]})
case("DELETE", roles + "/r1")
case("DELETE", roles + "/r1")
case("GET", users + "/bob")
case("DELETE", users + "/n")
case("DELETE", users + "/BOB")
case("DELETE", users + "/bob")

# A route the Python api-server serves, also behind the front door. It caches the users it has seen;
# a change made through either server must reach it at once.
def proxied(who):
    print("hook_meta", who, send("GET", "/ui/connections/hook_meta", token=tokens[who])[0])

case("POST", users, dict(bob, username="carol", email="carol@x.org", roles=[{"name": "Op"}]))
tokens["carol"] = login("carol", "pw")
proxied("carol")
case("PATCH", users + "/carol", {"roles": [{"name": "Viewer"}]})
proxied("carol")
case("PATCH", users + "/carol", {"roles": [{"name": "Op"}]})
proxied("carol")
case("PATCH", users + "/carol", {"password": "changed"})
proxied("carol")
tokens["carol"] = login("carol", "changed")
proxied("carol")
case("DELETE", users + "/carol")
proxied("carol")

# A role's permissions: 3.4.1 keeps a cached user's for `[fab] cache_ttl` seconds, the front door
# applies them at once.
read = {"action": {"name": "can_read"}, "resource": {"name": "Connections"}}
case("POST", roles, {"name": "conn", "actions": [read]})
case("POST", users, dict(bob, username="dan", email="dan@x.org", roles=[{"name": "conn"}]))
tokens["dan"] = login("dan", "pw")
proxied("dan")
case("PATCH", roles + "/conn", {"name": "conn", "actions": []})
status = send("GET", "/ui/connections/hook_meta", token=tokens["dan"])[0]
expected = 403 if BASE.endswith(":18080") else 200
assert status == expected, ("after the role change", BASE, status)
case("DELETE", users + "/dan")
case("DELETE", roles + "/conn")

for body in [{"username": "airflow", "password": "airflow"}, {"username": "airflow", "password": "x"},
             {}, {"username": 1, "password": "a"}, [1], b"abc", b"null", b"", b"{"]:
    case("POST", "/token/cli", body, auth=None)
    case("POST", "/token", body, auth=None)
PY
  rows >> "$2"
}

run http://localhost:8080 "$OUT/original"
run http://localhost:18080 "$OUT/rust"
diff "$OUT/original" "$OUT/rust" || { echo "different" >&2; exit 1; }
echo "identical: $(grep -c -- '->' "$OUT/rust") requests"
grep -q '^POST /fab/v1/users .*"username": "bob".* -> 200' "$OUT/rust"
grep -q '^hook_meta carol 200' "$OUT/rust"
grep -q '^hook_meta carol 403' "$OUT/rust"
if grep -v '/ui/connections/hook_meta' "$FALLBACK_LOG" > "$OUT/fallbacks"; then
  echo "the front door reached the original:" >&2
  cat "$OUT/fallbacks" >&2
  exit 1
fi
