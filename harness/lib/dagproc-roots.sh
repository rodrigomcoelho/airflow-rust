#!/usr/bin/env bash
# Host-side adapter for harnesses that run `airflow-dagproc` on the host while its Python child
# runs in the reference container: materialize host-visible roots for every configured bundle and
# print the `RUST_DAGPROC_BUNDLE_ROOT_MAP` JSON `{container_root: host_root}`.
set -euo pipefail
cd "$(dirname "$0")/../.."

dir="${1:?usage: dagproc-roots.sh <dir>}"
root="$(pwd)"
COMPOSE="docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml"
mkdir -p "$dir/trees"

$COMPOSE run --rm -T --no-deps -v "$root/scripts:/scripts:ro" \
  --entrypoint python airflow-dag-processor /scripts/dagproc_child.py --bundles 2>/dev/null \
  < /dev/null | tail -1 > "$dir/bundles.json"

.venv/bin/python - "$dir/bundles.json" "$root/dags" "$dir/trees" <<'PY' > "$dir/specs.tsv"
import json
import sys

specs = json.load(open(sys.argv[1]))
host_dags, trees = sys.argv[2], sys.argv[3]
for spec in specs:
    name, path = spec["name"], spec["path"].rstrip("/")
    if name == "dags-folder" or path == "/opt/airflow/dags":
        host = host_dags
    else:
        sanitized = "".join(ch if ch.isalnum() or ch in "-_." else "_" for ch in name)
        host = f"{trees}/{sanitized}"
    print(f"{path}\t{host}")
PY

while IFS=$'\t' read -r container host; do
  [ -n "$container" ] || continue
  if [ "$host" != "$root/dags" ] && [ ! -d "$host" ]; then
    mkdir -p "$host"
    # Through the compose service: a bundle can live under a mount (e.g. config/) that a bare
    # `docker run` of the image does not have.
    $COMPOSE run --rm -T --no-deps --entrypoint tar airflow-dag-processor \
      -cf - -C "$container" . 2>/dev/null < /dev/null | tar -xf - -C "$host"
  fi
done < "$dir/specs.tsv"

.venv/bin/python - "$dir/specs.tsv" <<'PY'
import json
import sys

mapping = {}
for line in open(sys.argv[1]):
    container, host = line.rstrip("\n").split("\t", 1)
    mapping[container.rstrip("/")] = host.rstrip("/")
print(json.dumps(mapping))
PY
