# Pinned Airflow 3.4.0 OpenAPI documents

`crates/airflow-ui-api/tests/openapi_drift.rs` checks the hand-transcribed DTOs and the
operations the port consumes against the OpenAPI documents of the pinned reference.

Source: `apache/airflow` tag `3.4.0`, commit `619a787ac81e8b7c8a9102fc78e3f0b00625d04e`
(`reference/airflow` in the working tree), files:

- `airflow-core/src/airflow/api_fastapi/core_api/openapi/v2-rest-api-generated.yaml`
  (sha256 `f738b072239d7ec60dc6a88fff8049ed5c01908400390a8b606e95b816454b0f`)
- `airflow-core/src/airflow/api_fastapi/core_api/openapi/_private_ui.yaml`
  (sha256 `c6b0e4e9cbe50f65bc25b815b98170b899cec64de9eb249dd2e3e38a6d29b497`)

`v2-rest-api.json` and `private-ui.json` are a direct YAML-to-JSON conversion of those
files (same keys, order and values), committed so the test never downloads anything.
Regenerate from the repo root with:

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
