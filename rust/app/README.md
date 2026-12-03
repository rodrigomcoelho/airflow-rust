# Front door

`run-original-stack`: o api-server em Rust (rotas nativas + proxy para o original) e o binário
`airflow` da imagem. Instalação e uso: [`../../README.md`](../../README.md). Estado e decisões:
[`../MAP.md`](../MAP.md) e [`../DECISIONS.md`](../DECISIONS.md).

    cargo run                                           # sobe em PORT (default 8080)
    RUST_ORIGINAL_UNIT_AIRFLOW_DAGS=original cargo run  # devolve a família "dags" ao original
