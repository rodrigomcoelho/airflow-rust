#!/usr/bin/env bash
# `airflow users create`: the native CLI must write the same FAB row and hash the password so the
# reference api-server accepts a login for the new user.
set -euo pipefail
exec < /dev/null
cd "$(dirname "$0")/../.."

MODE="${1:-original}"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
psql_q() { $COMPOSE exec -T postgres psql -U airflow -d airflow -X -q -A -t -c "$1" < /dev/null; }
cli() {
  if [ "$MODE" = "--rust" ]; then
    sh scripts/run-rust-cli.sh "$@"
  else
    sh scripts/run-original-cli.sh "$@"
  fi
}

sh scripts/db-reset.sh >/dev/null
{
  echo '### create'
  cli users create --username harness_user --firstname Harness --lastname User \
    --email harness@example.com --role Admin --password secretpw 2>&1 || echo "exit=$?"
  echo '### duplicate'
  cli users create --username harness_user --firstname Harness --lastname User \
    --email harness@example.com --role Admin --password secretpw 2>&1 || echo "exit=$?"
  echo '### invalid role'
  cli users create --username other_user --firstname Other --lastname User \
    --email other@example.com --role Nope --password secretpw 2>&1 || echo "exit=$?"
  echo '### login'
  curl -sS -o /tmp/users-login.json -w 'status=%{http_code}\n' -X POST \
    -H 'Content-Type: application/json' \
    -d '{"username":"harness_user","password":"secretpw"}' http://localhost:8080/auth/token
  echo '### row'
  psql_q "select u.username || '|' || u.first_name || '|' || u.last_name || '|' || u.email
                  || '|' || u.active || '|' || r.name || '|' || u.login_count
                  || '|' || u.fail_login_count
             from ab_user u
             join ab_user_role ur on ur.user_id = u.id
             join ab_role r on r.id = ur.role_id
            where u.username in ('harness_user', 'other_user')
            order by u.username"
} > /tmp/users-out.txt
# The reference CLI logs startup warnings from Flask/FAB; they are not command behaviour.
grep -vE '^[0-9]{4}-[0-9]{2}-[0-9]{2}T' /tmp/users-out.txt
