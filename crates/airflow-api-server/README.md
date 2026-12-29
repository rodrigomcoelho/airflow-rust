# Front door

`run-original-stack`: o api-server em Rust (rotas nativas + proxy para o original) e o binário
`airflow` da imagem. Instalação e uso: [`../../README.md`](../../README.md). Estado e decisões:
[`../../docs/MAP.md`](../../docs/MAP.md) e [`../../docs/DECISIONS.md`](../../docs/DECISIONS.md).

    cargo run --bin run-original-stack # sobe em PORT (default 8080)
    env RUST_ORIGINAL_UNIT_AIRFLOW_DAGS=original cargo run --bin run-original-stack # devolve a família "dags" ao original
