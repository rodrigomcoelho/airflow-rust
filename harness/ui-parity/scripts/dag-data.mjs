#!/usr/bin/env node
// Extract one serialized DAG payload from `dagproc_child.py --file` output.
//
// Airflow logs to stdout before the JSON line, so take the last line that starts with `{` and
// print `dags[0].data` compactly for `seed.sh` to wrap in a dollar-quoted SQL literal.
import { readFileSync } from "node:fs";

const expected = process.argv[2];
const raw = readFileSync(0, "utf8");
const lines = raw.split("\n").filter((line) => line.startsWith("{"));

if (lines.length === 0) {
  console.error("dag-data: no JSON line in the dag-processor output");
  process.exit(1);
}

const parsed = JSON.parse(lines.at(-1));
const dag = parsed.dags?.[0];

if (!dag || dag.dag_id !== expected || !dag.data) {
  console.error(`dag-data: expected one ${expected} payload, got ${JSON.stringify(dag?.dag_id)}`);
  process.exit(1);
}

process.stdout.write(JSON.stringify(dag.data));
