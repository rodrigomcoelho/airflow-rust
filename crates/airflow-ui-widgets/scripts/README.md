# Golden layout generator

`generate-golden.mjs` produces the `tests/golden/*.expected.json` files with
`elkjs` 0.12.1, the version the React UI ships
(`airflow-core/src/airflow/ui/package.json`). It is not part of the Cargo build.

```sh
cd crates/airflow-ui-widgets/scripts
npm install
node generate-golden.mjs
```

Measurements match the server fallback in `src/graph/elk.rs`
(`max(200, codePointCount * 9)`), which is also the upstream fallback when a
canvas is unavailable (`elkGraphUtils.ts:75-83`). The script ports the same
`generateElkGraph`, group edge rewriting and `flattenGraph` steps as the Rust
code; keeping the fixtures as the shared input means a drift in either
implementation shows up as a position diff.

The golden test (`tests/golden.rs`) compares node `x`/`y`/`width`/`height`, edge
sections, label coordinates and the root size with a 0.01 tolerance for the ELK
0.12.1 → 0.12.2 port.
