# Pinned Airflow 3.4.1 OpenAPI documents

`crates/airflow-ui-api/tests/openapi_drift.rs` checks the hand-transcribed DTOs and the
operations the port consumes against the OpenAPI documents of the pinned reference.

Source: `apache/airflow` tag `3.4.1`, commit `d598b0dce41b5718769a4162c76da183246ab84b`
(`reference/airflow` in the working tree), files:

- `airflow-core/src/airflow/api_fastapi/core_api/openapi/v2-rest-api-generated.yaml`
  (sha256 `afbb63bf061e154f0097b7f98d76c5473d5a5f537a30b4c2c0096f4295d6443f`)
- `airflow-core/src/airflow/api_fastapi/core_api/openapi/_private_ui.yaml`
  (sha256 `2bd2817a7d3bafd265359db5aa5d5d093f417c9cad2c9e0d448717288e9bec8c`)

`v2-rest-api.json` and `private-ui.json` are a direct YAML-to-JSON conversion of those
files (same keys, order and values), committed so the test never downloads anything.
Regenerate from the repo root, with `reference/airflow` checked out at `3.4.1`:

```sh
ruby -ryaml -rjson -e '
  base = "reference/airflow/airflow-core/src/airflow/api_fastapi/core_api/openapi/"
  {
    "v2-rest-api-generated.yaml" => "crates/airflow-ui-api/tests/fixtures/openapi/v2-rest-api.json",
    "_private_ui.yaml" => "crates/airflow-ui-api/tests/fixtures/openapi/private-ui.json",
  }.each do |src, dst|
    File.write(dst, JSON.pretty_generate(YAML.load_file(base + src)) + "\n")
  end
'
```

Do not edit these files by hand: a contract change updates the reference pin first, then
this fixture and the tables in `tests/openapi_drift.rs`.
