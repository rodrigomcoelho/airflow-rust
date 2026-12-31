[English](README.md) | Português (Brasil)

# rust-airflow

O Apache Airflow 3.4.1 reescrito em Rust.

O repositório implementa o stack definido pelo compose quickstart do Apache Airflow 3.4.1:
api-server (API v2, UI e `/execution/`), CLI, schema do PostgreSQL, autenticação, scheduler,
dag-processor, worker e triggerer. Os serviços de longa duração são binários Rust. **DAGs e tasks
continuam em Python**, no CPython da imagem 3.4.1. A meta é que o Python rode só código do usuário;
**isso ainda não foi alcançado**, veja [Status](#status). As releases usam o SemVer do projeto (veja
[Versões e releases](#versões-e-releases)); as imagens de release são publicadas em
`ghcr.io/rodrigomcoelho/airflow-rust` para linux/amd64 e linux/arm64.

## Status

Esta seção descreve o branch `main`; a de [Desempenho](#desempenho-preliminar) diz o que mediu. O
[Início rápido](#início-rápido) instala a última release, `0.3.3`; o que foi mesclado depois <!-- x-release-please-version -->
dela não está nessa imagem.

O comportamento é comparado com o Apache Airflow 3.4.1 pelos scripts em [`harness/`](harness/), que
rodam os dois stacks e comparam os resultados; há um workflow noturno configurado para rodar todos.
Uma comparação que passa cobre o que ela envia, não toda entrada possível. O que ainda falta está em
[`docs/FUNCTIONAL_GAPS.md`](docs/FUNCTIONAL_GAPS.md) e
[`docs/FUNCTIONAL_GAPS_SCHEDULER.md`](docs/FUNCTIONAL_GAPS_SCHEDULER.md), por exemplo:

- não há KubernetesExecutor, e só um Celery ou um `LocalExecutor`;
- o worker não envia eventos do Celery e responde apenas `ping`, então o Flower não o enxerga;
- a Execution API só suporta `jwt_secret` com HS512;
- com um arquivo de certificado raiz do banco, os modos TLS `require` e `verify-*` também confiam
  nas CAs do sistema.

| Parte | Rust | Python que ainda roda |
| --- | --- | --- |
| api-server (API v2, UI, `/execution/`, autenticação) | front door | o api-server original, iniciado ao lado, responde o que não é nativo; filhos pequenos para links de plugins, configuração, secrets backends, timetables de plugins e listeners de plugins (chamados depois do commit) |
| scheduler | loop de agendamento | filhos para callbacks de executor e para o hook de mutação de task instance; um filho para timetables de plugins e um para os listeners de Dag run |
| dag-processor | gerenciador | um filho importa, faz o parse e serializa os arquivos de DAG e roda os callbacks deles |
| worker | worker e supervisor | o task runner do Airflow, um fork por task; um supervisor Python completo com log remoto, OpenTelemetry e algumas outras configurações |
| triggerer | gerenciador | um runner que hospeda os triggers |
| CLI | comandos comuns | todo o resto roda `python -m airflow` |
| init (`airflow.cfg`, `db migrate`, usuário admin) | nativo | nenhum |

A sondagem de inventário [`harness/no-python/run.sh`](harness/no-python/run.sh) envia uma requisição
mínima por operação e comando e registra quais ainda chegam ao Python
([lista](harness/no-python/expected.txt)):

- **HTTP:** 36 de 190 operações. 33 são rotas de dados `/ui` usadas pela UI React (a sondagem roda
  em modo React). As outras três são `POST /api/v2/connections/enqueue-test`, `/security/users/list/` e
  `/pluginsv2`.
- **CLI:** 100 de 132 comandos, chamados com os argumentos mínimos. Alguns deles são nativos com as
  flags usuais (veja [CLI](#cli)).

A sondagem não vê proxies que dependem de dados, flags ou configuração (por exemplo deployments
multi-team ou outro auth manager). Os detalhes, nem todos atualizados até o último commit, estão em
[`docs/PYTHON_FALLBACKS.md`](docs/PYTHON_FALLBACKS.md). Plano e decisões:
[`docs/MAP.md`](docs/MAP.md) e [`docs/DECISIONS.md`](docs/DECISIONS.md).

## Desempenho (preliminar)

### Contra o Apache Airflow 3.4.1

Release `0.3.3` (a imagem publicada) contra o original, medida em 2026-12-31 em um Mac arm64
(VM do Docker com 4 vCPU e 8 GiB), mesmas DAGs e configuração, um stack por vez,
`dag_file_processor_timeout` elevado para 1800 s nos dois. Harness: [`harness/bench`](harness/bench/README.md).

| Métrica | 143 DAGs: Airflow | 143 DAGs: Rust | 1199 DAGs: Airflow | 1199 DAGs: Rust |
|---|---:|---:|---:|---:|
| Memória estável, todos os serviços (MiB) | ~1797 | ~767 | ~1856 | ~785 |
| Parse a frio (s) | 26,9 | 8,6 | 70,0 | 22,8 |
| Edição de arquivo de DAG percebida, p50 (s) | 0,54 | 1,55 | 2,33 | 0,53 |
| Edição de arquivo de DAG percebida, p95 (s) | 2,49 | 3,11 | 11,03 | 2,31 |
| Arquivo de DAG adicionado / removido (s) | 0,71 / 2,07 | 0,91 / 0,89 | 2,14 / 1,98 | 0,38 / 1,09 |
| Vazão (tasks/s, 240 tasks) | 13,6 | 24,9 | 9,4 | 23,5 |
| Memória do dag processor (MiB) | 229 | 147 | 256 | 169 |

Cada valor é a mediana de 3 execuções; uma execução tem 10 edições e um arquivo adicionado e
removido. **O stack Rust foi mais lento para perceber um arquivo editado e um arquivo adicionado com
143 DAGs** (causa não investigada), e o Postgres dele usou mais memória (incluída nos totais).

O dag processor também foi executado sozinho por uma janela de 10 minutos, em outro conjunto de
arquivos de DAG, parte deles importando operators de providers (uma execução por célula):

| Dag processor sozinho | 100 arquivos: Airflow | 100 arquivos: Rust | 1000 arquivos: Airflow | 1000 arquivos: Rust |
|---|---:|---:|---:|---:|
| Primeiro parse completo (s) | 13,0 | 8,8 | 38,3 | 29,8 |
| CPU (% de um núcleo) | 20 | 11 | 175 | 77 |
| Memória, working set médio (MiB) | 420 | 354 | 456 | 276 |

Havia outros programas rodando na máquina. A UI, a API sob carga e x86 não foram medidos.

### Pré-import no worker (Rust antes e depois)

Não é uma comparação com o Airflow. Commit `46ed0bb8` contra `eb78799e`, apenas arm64, 3
repetições intercaladas, 16 tasks concorrentes (trivial / pandas / hook do BigQuery):

| Worker Rust | Antes | Depois |
|---|---|---|
| Memória privada por task (MiB) | 61 / 97 / 159 | 29 / 73 / 113 |
| Total do worker (MiB) | 1096 / 1672 / 2673 | 601 / 1303 / 1954 |
| Tempo por task (ms) | 259 / 371 / 586 | 49 / 163 / 317 |
| Zygote ocioso, privada (MiB) | 106 | 123 |

x86 e outros operators não foram medidos. Essa mudança está nas releases a partir da `0.3.0`.

## Início rápido

Este roteiro segue o guia de Docker Compose do Apache Airflow: baixar um arquivo do compose,
inicializar o ambiente, inicializar o banco, subir o stack, abrir a UI, rodar um DAG e limpar. A
mesma sequência está em [`scripts/quickstart.sh`](scripts/quickstart.sh), que a CI executa de ponta
a ponta.

### Pré-requisitos

- Docker Engine com Compose v2.17 ou mais novo (Docker Desktop ou colima no macOS).
- No macOS com colima, rode o quick start dentro do seu diretório home (por exemplo `~/airflow`): o
  colima compartilha apenas o home com os containers por padrão, então em `/tmp` ou outros caminhos
  os mounts de `dags/`, `logs/` e `config/` ficam vazios e a DAG nunca aparece.
- Pelo menos 4 GB de memória para o Docker (8 GB recomendado) e cerca de 10 GB de disco.
- Porta **8080** livre.
- `curl` e `openssl`.
- Nenhum Python, git clone ou build local é necessário neste caminho.

As imagens de release são publicadas para linux/amd64 e linux/arm64 (Apple Silicon as executa
nativamente). Compile a partir do código-fonte só se quiser uma imagem modificada ou código não
lançado (veja [Compilar a partir do código-fonte](#compilar-a-partir-do-código-fonte)).

### Baixar o arquivo do compose

```bash
curl -Lfo docker-compose.yaml 'https://raw.githubusercontent.com/rodrigomcoelho/airflow-rust/v0.3.3/docker-compose.yaml' # x-release-please-version
```

O arquivo é salvo como `docker-compose.yaml` para os comandos `docker compose` abaixo o
encontrarem sem `-f`.

### Inicializar o ambiente

```bash
mkdir -p ./dags ./logs ./plugins ./config

id -u | sed 's/^/AIRFLOW_UID=/' > .env
openssl rand -base64 32 | tr '+/' '-_' | sed 's/^/FERNET_KEY=/' >> .env
openssl rand -hex 32 | sed 's/^/AIRFLOW__API_AUTH__JWT_SECRET=/' >> .env
printf '%s\n' AIRFLOW__CORE__LOAD_EXAMPLES=false _AIRFLOW_WWW_USER_USERNAME=airflow _AIRFLOW_WWW_USER_PASSWORD=airflow >> .env
```

Esses comandos funcionam sem alteração em bash, zsh e fish. Baixe o DAG de exemplo:

```bash
curl -Lfo dags/canary.py 'https://raw.githubusercontent.com/rodrigomcoelho/airflow-rust/v0.3.3/dags/canary.py' # x-release-please-version
```

O `AIRFLOW_UID` é o dono dos diretórios montados; no macOS use `50000` se aparecerem avisos de
permissão. O `FERNET_KEY` cifra variables e connections em repouso, e o
`AIRFLOW__API_AUTH__JWT_SECRET` assina os tokens da API. O `AIRFLOW__CORE__LOAD_EXAMPLES=false`
limita o primeiro parse às DAGs de `dags/` (o padrão do stack é `true`). O `curl` acima coloca o
DAG de exemplo usado abaixo em `dags/`.

O arquivo do compose vem da última release marcada e usa a imagem dessa release por padrão. Para
rodar outra release, adicione `AIRFLOW_IMAGE_NAME=ghcr.io/rodrigomcoelho/airflow-rust:X.Y.Z` ao
`.env`; a seção [Versões e releases](#versões-e-releases) lista as tags.

### Inicializar o banco de dados

```bash
docker compose up airflow-init
```

O serviço de init cria o `config/airflow.cfg`, roda `db migrate` e cria o usuário admin
(`airflow`/`airflow`). Ele termina com código 0 quando conclui.

### Subir o stack

```bash
docker compose up -d
docker compose ps   # espere até os sete serviços ficarem healthy
```

### UI web

A imagem entrega duas UIs. A padrão é a reescrita em Rust (Dioxus). Ela cobre as
82 rotas de página do router do Airflow 3.4.1. Outros caminhos (páginas de segurança do FAB,
`/pluginsv2` legado, URLs top-level desconhecidas) e deployments multi-team com um auth manager
diferente de `SimpleAuthManager` continuam no fallback Python/React; `core.multi_team` com
`SimpleAuthManager` roda nativamente na UI Rust.

Para usar a UI React, defina o modo como `react` e recrie o api-server (sem rebuild):

```bash
printf '%s\n' AIRFLOW__RUST_UI__MODE=react >> .env
docker compose up -d --force-recreate airflow-apiserver
```

A opção equivalente no `airflow.cfg` é `[rust_ui] mode = rust|react`; os valores válidos são `rust`
(o padrão) e `react`, e um valor vazio ou desconhecido usa `rust` (um valor inválido registra um
aviso no startup). `AIRFLOW__RUST_UI__MODE` sobrescreve o `airflow.cfg`; uma variável vazia também
conta como definida, então remova a linha em vez de deixá-la em branco.

### Acessar a UI e a API

- **UI:** <http://localhost:8080> — entre com `airflow`/`airflow` (ou as credenciais do `.env`).
- **API v2:** pegue um token e envie em `Authorization: Bearer`:

```bash
curl -s http://localhost:8080/api/v2/monitor/health

curl -s -X POST http://localhost:8080/auth/token \
  -H 'Content-Type: application/json' \
  -d '{"username":"airflow","password":"airflow"}' \
  | sed -n 's/.*"access_token":"\([^"]*\)".*/Authorization: Bearer \1/p' > .auth-header

curl -s -H @.auth-header http://localhost:8080/api/v2/dags
curl -s -H @.auth-header http://localhost:8080/api/v2/version
```

O `.auth-header` guarda o token bearer e funciona sem alteração em bash, zsh e fish. O token
expira; rode o comando de login de novo para atualizar o `.auth-header`.

### Rodar o DAG de exemplo

O canário é somente manual e nasce pausado. Despause e crie uma run:

```bash
curl -s -X PATCH -H @.auth-header -H 'Content-Type: application/json' \
  -d '{"is_paused":false}' http://localhost:8080/api/v2/dags/canary

curl -s -X POST -H @.auth-header -H 'Content-Type: application/json' \
  -d '{"dag_run_id":"quickstart","logical_date":"2026-11-26T00:00:00Z"}' \
  http://localhost:8080/api/v2/dags/canary/dagRuns

curl -s -H @.auth-header \
  http://localhost:8080/api/v2/dags/canary/dagRuns/quickstart
```

Repita o último comando (ou acompanhe Graph/Grid na UI) até o `state` ser `success`. A task de
retry falha uma vez de propósito e o sensor deferido espera cinco segundos, então a run leva alguns
segundos. Os logs das tasks ficam em `logs/`. O script espera com timeout.

### Limpar

```bash
docker compose down -v
rm -f .auth-header
```

Isso remove os containers, o volume do Postgres e o arquivo de token `.auth-header`. Remova também
o diretório para começar do zero.

Os comandos acima são a mesma sequência de [`scripts/quickstart.sh`](scripts/quickstart.sh); o
`.github/workflows/quickstart.yml` roda esse script em um diretório novo a cada push no `main` e nos pull requests que mudam código.

## Versões e releases

O rust-airflow usa o [SemVer](https://semver.org/) do próprio projeto, começando em `0.1.0`. A
versão do Apache Airflow é metadado de compatibilidade, não a versão do projeto: `airflow version`
e `GET /api/v2/version` continuam reportando `3.4.1` por paridade, e o mesmo valor aparece na label
`io.github.rodrigomcoelho.airflow-rust.airflow-version` da imagem.

| rust-airflow | Apache Airflow |
| --- | --- |
| `0.1.x` a `0.3.x` (última: `0.3.3`) | `3.4.1` | <!-- x-release-please-version -->

As imagens de release são publicadas para linux/amd64 e linux/arm64 em
`ghcr.io/rodrigomcoelho/airflow-rust`:

| Tag | Significado |
| --- | --- |
| `latest` | release estável mais nova; só muda em release estável |
| `X.Y.Z` | release estável exata, fixada |
| `X.Y` | patch mais novo de uma linha minor |
| `X` | release mais nova de uma linha major, a partir de `1.0.0` |
| `X.Y.Z-rc.N` | release candidate para teste; nunca vira `latest` |

Só release candidates e releases publicam imagens. Todo push para `main` compila e testa as
duas arquiteturas; um pull request faz isso só para amd64, e não faz quando muda apenas documentação
ou scripts de harness. Nenhum dos dois publica nada. Para rodar código não lançado, compile a partir
de um checkout com `compose.build.yaml` (veja
[Compilar a partir do código-fonte](#compilar-a-partir-do-código-fonte)).

Release candidates são anunciadas como pré-releases do GitHub com um compose fixado na imagem da RC
e `SHA256SUMS`. Teste uma em um diretório com o `.env` do início rápido:

```bash
curl -Lfo docker-compose.yaml \
  https://github.com/rodrigomcoelho/airflow-rust/releases/download/v0.1.0-rc.1/docker-compose.yaml
docker compose up airflow-init
docker compose up -d
```

Para reaproveitar um compose existente, use
`AIRFLOW_IMAGE_NAME=ghcr.io/rodrigomcoelho/airflow-rust:0.1.0-rc.1`.

Toda imagem de RC é assinada com cosign keyless (OIDC do GitHub) e carrega atestados de SBOM e
proveniência do build nativo. Verifique a assinatura antes de rodar uma release, com o cosign v3
(o cosign 2.4.1 responde `no signatures found`):

```bash
cosign verify ghcr.io/rodrigomcoelho/airflow-rust:0.1.0 \
  --certificate-identity https://github.com/rodrigomcoelho/airflow-rust/.github/workflows/release-candidate.yml@refs/heads/main \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

O processo, a checagem de promoção e os passos do mantenedor estão em [`RELEASING.md`](RELEASING.md).

Antes de atualizar uma instalação existente, leia
[Upgrading and rolling back](docs/UPGRADING.md) (em inglês): atualização e rollback.

## Compilar a partir do código-fonte

Use este caminho a partir de um checkout do repositório quando quiser compilar a imagem localmente
(inclusive para a sua arquitetura ou com um Dockerfile modificado) ou trabalhar no código:

```bash
git clone https://github.com/rodrigomcoelho/airflow-rust.git
cd airflow-rust

cp .env.example .env
# Preencha FERNET_KEY e AIRFLOW__API_AUTH__JWT_SECRET com os comandos openssl do início rápido.
# No Linux, ajuste AIRFLOW_UID para `id -u`; no macOS, 50000 funciona.

docker compose -p airflow-rust -f docker-compose.yaml -f compose.build.yaml up -d --build
docker compose -p airflow-rust -f docker-compose.yaml -f compose.build.yaml ps
```

O `compose.build.yaml` adiciona o contexto do Dockerfile e marca a imagem como `rust-airflow:local`.
O stack publicado precisa só do `docker-compose.yaml`.

## Adicionar seus DAGs

Coloque um arquivo `.py` em `dags/` (bind mount). O dag-processor faz o parse do bundle
`dags-folder` e a DAG aparece na UI/API no próximo parse. Use `airflow.sdk` e os providers que já
vêm na imagem 3.4.1. O compose empacotado fixa `_PIP_ADDITIONAL_REQUIREMENTS` como vazio; para
adicionar pacotes Python, estenda o `Dockerfile` e compile com o `compose.build.yaml`.

## CLI

Rode estes comandos no diretório do seu arquivo do compose:

```bash
docker compose exec airflow-apiserver airflow version
docker compose exec airflow-apiserver airflow dags list

# shell isolado (profile debug)
docker compose run --rm airflow-cli airflow dags list
```

No `main`, `version`, `config list`/`get-value`, `dags list`, `pools`, `variables`, `connections`,
`jobs check`, `users create`/`list`/`delete`, `db migrate`/`check`/`check-migrations`/`reset`/
`shell`, `scheduler`, `triggerer`, `dag-processor` e `celery worker` são nativos, mas não em todo
formato (`celery worker` aceita apenas `-q` e `-n`). O restante roda `python -m airflow` na imagem,
ou `scripts/run-original-cli.sh` em um checkout de desenvolvimento.

## Scheduler

O scheduler nativo cobre o subconjunto inventariado em
[`docs/FUNCTIONAL_GAPS_SCHEDULER.md`](docs/FUNCTIONAL_GAPS_SCHEDULER.md); um recurso de DAG que ele
ainda não executa deixa uma linha `scheduler unsupported feature` em `dag_warning` em vez de falhar
em silêncio. Para rodar o scheduler de referência 3.4.1 no lugar, pare o nativo e suba o serviço de
referência do stack (checkout de desenvolvimento):

```bash
docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml up -d airflow-scheduler
```

O `scripts/run-original-stack.sh` sobe todo o stack de referência do mesmo jeito; apague antes os
avisos `scheduler unsupported feature` (veja `docs/FUNCTIONAL_GAPS_SCHEDULER.md`).

## Problemas comuns

- **Porta 8080 ocupada** — é o stack de referência; pare-o antes (projeto `airflow-original`).
- **Serviço unhealthy** — veja `docker compose logs <serviço>`; o api-server só sobe depois que o
  `airflow-init` termina.
- **Variables/connections falham ao gravar** — `FERNET_KEY` vazio ou inválido no `.env`.
- **O primeiro `up` demora** — a imagem é grande; o primeiro pull depende da sua rede. Um build
  local também compila os binários Rust em release.
- **Permissão negada em `dags/`/`logs/` (Linux)** — ajuste `AIRFLOW_UID` no `.env` para `id -u`.
- **Task parada em queued** — as tasks são roteadas para a própria `queue` (como no Airflow), então
  um worker precisa ouvir essa fila. Inicie um com `airflow celery worker -q my_queue` (separadas
  por vírgula para várias, ex.: `-q default,my_queue`) ou `airflow-worker -q my_queue`; sem a flag o
  worker serve `[operators] default_queue`.
- **Apple Silicon** — a imagem publicada inclui `linux/arm64`, então roda nativamente; não é preciso
  emulação nem build local.

## Desenvolvimento

O port é verificado por comparações, replay e goldens contra o Apache Airflow 3.4.1 congelado (tag 3.4.1). Um
gate completo precisa do stack de referência na porta 8080 (projeto compose `airflow-original`) e
do `.venv` do repositório (o ambiente Python 3.4.1 usado pelos scripts):

```bash
sh harness/all.sh            # todos os passos; cada harness reseta o DB
sh harness/all.sh --replay   # também os corpora HTTP e CLI gravados (lento)
```

Os crates vivem num único Cargo workspace na raiz. Compile e teste tudo de lá, ou escolha um crate:

```bash
cargo build --workspace --locked
cargo test --workspace --locked
cargo test -p airflow-auth
```

Antes de enviar, rode `cargo fmt --all` e `cargo clippy --workspace --all-targets --locked -- -D warnings`; a CI roda os dois em todo pull request e no `main`. Um pull request pula os jobs pesados quando muda só documentação ou scripts de harness, ou quando só isso mudou desde um head que já passou (`.github/actions/light-change`).

Estado e decisões: [`docs/MAP.md`](docs/MAP.md) e [`docs/DECISIONS.md`](docs/DECISIONS.md).

## Arquivos do compose

Cinco arquivos: o stack Rust publicado, o stack de referência, um overlay de build local e dois
overlays de harness. O `docker-compose.yaml` é o que os usuários rodam.

### `docker-compose.yaml`

O stack Rust, com a tag da imagem fixada na release que publica o arquivo. Os mesmos serviços,
portas e volumes do stack de referência, com healthchecks equivalentes; os serviços de longa duração
são binários Rust, com os processos Python listados em [Status](#status). É o stack que você roda:

```bash
docker compose -p airflow-rust -f docker-compose.yaml up -d
```

### `compose.reference.yaml`

O compose quickstart do Apache Airflow 3.4.1, sem modificações. É o stack de referência com o qual
o port é comparado e roda como projeto `airflow-original`:

```bash
docker compose -p airflow-original -f compose.reference.yaml up -d
```

### `compose.build.yaml`

O overlay de build local. Ele adiciona o contexto do Dockerfile aos serviços e marca a imagem como
`rust-airflow:local`; use a partir de um checkout:

```bash
docker compose -p airflow-rust -f docker-compose.yaml -f compose.build.yaml up -d --build
```

### `compose.harness.yaml`

Overlay do stack de referência usado pelo harness de paridade. Publica o Postgres em
`127.0.0.1:${AIRFLOW_DB_PORT:-15432}` e o Redis em `127.0.0.1:${AIRFLOW_REDIS_PORT:-16379}` para
que os binários Rust no host alcancem os dois; o bind em loopback mantém as credenciais de
desenvolvimento fora da LAN:

```bash
docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml up -d
```

### `compose.execution.yaml`

Overlay do stack de referência que aponta o worker Celery Python para a Execution API nativa em
Rust no host (`host.docker.internal:18093`). O `harness/execution/run.sh` usa esse arquivo:

```bash
docker compose -p airflow-original -f compose.reference.yaml -f compose.harness.yaml \
  -f compose.execution.yaml up -d airflow-worker
```

## Segredos de desenvolvimento

Os fixtures gravados em `harness/fixtures/rust/app-cases/`, `harness/fixtures/rust/inputs/` e `harness/`, e os scripts de harness,
usam o segredo de desenvolvimento `rust-airflow-dev-jwt-secret-1f4b8c2e` para assinar os JWTs. É um
valor público, usado só para replay e testes: **nunca use esse valor em um deployment**. O stack
empacotado exige `AIRFLOW__API_AUTH__JWT_SECRET` no `.env`.

## Licença

Apache License 2.0. Esta é uma implementação independente que reutiliza partes derivadas do Apache
Airflow 3.4.1; os arquivos copiados mantêm os cabeçalhos originais. Veja [`LICENSE`](LICENSE) e
[`NOTICE`](NOTICE) para a atribuição completa.
