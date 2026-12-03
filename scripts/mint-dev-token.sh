#!/usr/bin/env bash
# Mint the dev-only token used by the HTTP corpus. The secret is the one in .env
# (AIRFLOW__API_AUTH__JWT_SECRET); exp=2100 so recorded cases do not expire.
# Dev-only, but it is still a bearer token: the file stays owner-readable.
set -euo pipefail
cd "$(dirname "$0")/.."
.venv/bin/python - <<'PY'
import os, time, jwt, pathlib
secret = "rust-airflow-dev-jwt-secret-1f4b8c2e"
now = int(time.time())
tok = jwt.encode(
    {"sub": "1", "jti": "00000000000000000000000000000001", "iss": "airflow",
     "aud": "apache-airflow", "nbf": now, "exp": 4102444800, "iat": now},
    secret, algorithm="HS512")
token_path = pathlib.Path("rust/.dev-token")
token_path.write_text(tok)
os.chmod(token_path, 0o600)
print(f"{len(tok)} bytes -> rust/.dev-token")
PY
