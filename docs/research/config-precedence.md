# Configuration and secrets — Airflow 3.4.0

Reference: `reference/airflow` @ `619a787ac81e8b7c8a9102fc78e3f0b00625d04e` (3.4.0). Live stack: `docker compose -p airflow-original`
(image `apache/airflow:3.4.0`, Python 3.13.18). "Observed" blocks are real `docker compose ... exec -T airflow-apiserver ...`
output, no TTY, no color. Paths are relative to `reference/airflow` unless prefixed `repo:` (`compose.reference.yaml`, `.env`).

## 0. Why `airflow-init` works

`repo:compose.reference.yaml:260` mkdirs `/opt/airflow/{logs,dags,plugins,config}`, then `:271` runs `/entrypoint airflow config list >/dev/null`.
`main` imports `airflow.configuration` first (`airflow-core/src/airflow/__main__.py:36`, so `conf` is built+validated), then for every
subcommand except `lazy_loaded`/`version` calls `write_default_airflow_configuration_if_needed()` (`.../__main__.py:54-60`). That creates
`AIRFLOW_CONFIG` with descriptions + defaults when absent (`airflow-core/src/airflow/configuration.py:600-649`), mode `0600`
(`:638, 706-715`). Observed:

```
$ AIRFLOW_HOME=/tmp/ah1 AIRFLOW_CONFIG=/tmp/ah1/airflow.cfg airflow config list >/dev/null
-rw------- 196239 bytes  /tmp/ah1/airflow.cfg     # + logs/ dir created as a side effect
$ AIRFLOW_HOME=/tmp/ah2 AIRFLOW_CONFIG=/tmp/ah2/airflow.cfg airflow version; ls /tmp/ah2
logs                                              # 'version' skips the write (__main__.py:54)
```

Any other subcommand triggers the write (`config get-value`, `db migrate` ← `:317` `_AIRFLOW_DB_MIGRATE`); `airflow --help` does not
(argparse exits first). A diff of the fresh file against `repo:config/airflow.cfg` shows only `AIRFLOW_HOME`-derived paths, i.e. init
writes pure defaults.

## 1. Resolution order

`AirflowConfigParser` is a thin core subclass (`.../configuration.py:169-213`) of the shared parser
(`shared/configuration/src/airflow_shared/configuration/parser.py:240`): **all** lookup/parse logic lives in `shared/`; core only adds
defaults, providers, validators and the file writer. `_lookup_sequence` (`.../parser.py:304-324`), first hit wins:

| # | source | code | notes |
|---|---|---|---|
| 1 | env `AIRFLOW__{SECTION}__{KEY}` | `_get_environment_variables` `parser.py:1189-1211` | also `_CMD` and `_SECRET` for sensitive keys (`1143-1160`) |
| 2 | `airflow.cfg` | `_get_option_from_config_file` `parser.py:1213-1236` | read once at import (`configuration.py:665`) |
| 3 | `[section] key_cmd` | `_get_option_from_commands` `parser.py:1238-1262` | `shlex.split` + subprocess (`155-168`), sensitive only |
| 4 | secrets backend | `_get_option_from_secrets` `parser.py:1264-1288` | only if `key_secret` exists + key sensitive (`1180-1187, 810-824`) |
| 5 | `config.yml` defaults | `_get_option_from_defaults` `parser.py:1290-1304` | `{AIRFLOW_HOME}` already expanded |
| 6 | provider metadata defaults | `parser.py:318-323, 420-434` | lowest |
| 7 | `provider_config_fallback_defaults.cfg` | `parser.py:404-418` | lowest |

Nothing found → `fallback=` returns it (even `None`), else `log.warning("section/key [s/k] not found in config")` +
`AirflowConfigException("section/key [s/k] not found in config")` (`parser.py:1458-1465`). Env is re-read on **every** `get()`;
cfg/defaults are frozen at import — so `conf.set()`/env mutations mid-process are visible to later reads (`parser.py:502-506`,
`api_fastapi/auth/tokens.py:575-577`). A startup snapshot diverges from Airflow here.

Defaults come from `config_templates/config.yml` via `retrieve_configuration_description()` (`configuration.py:143-166`),
`create_default_config_parser()` (`:583-597`) and `configure_parser_from_configuration_description()` (`parser.py:183-209`). Each option
has `description/default/type/example` plus optional `is_template`, `sensitive`, `version_deprecated`, `deprecation_reason`
(e.g. `.../config.yml:239-245`) and `version_added`. `type:` is schema/documentation only — the parser never coerces by it. Provider
sections are merged at `configuration.py:160-165` + `parser.py:326-382` (why `[celery]`, `[fab]`, `[postgres]`, `[common.io]` appear).
`AIRFLOW_HOME`/`AIRFLOW_CONFIG` resolve at import (`configuration.py:796-799`): `$AIRFLOW_HOME` or `~/airflow` (`:552-554`),
`$AIRFLOW_CONFIG` or `$AIRFLOW_HOME/airflow.cfg` (`:557-562`), both through looping `expanduser(expandvars(x))` (`parser.py:139-152`).
`[core] airflow_home` in the cfg is deprecated and warns (`configuration.py:666-684`). Import ends with `conf.validate()`
(`:822-824` → `:215-223`): sqlite version, enums, deprecated values, postgres scheme rewrite.

## 2. Parsing quirks

**Case.** `get()`/`set()` lowercase section+key (`parser.py:1322-1323, 1767-1780`); env names are uppercased, with dots in the *section*
→ `_` (`1138-1141`, `[common.io]` → `AIRFLOW__COMMON_IO__…`); `optionxform` is identity (`1797-1807`). So keys in `airflow.cfg` must be
lowercase or they are unreachable — verified with `conf.read_string("[core]\nUPPER_ONLY = u\n")`: `get("core","upper_only")` → `MISS`,
`get("core","MixedCase")` → `MISS`, `has_option("core","mixedcase")` → `False`. Section names are case-sensitive
(`has_section("CORE") == False`). A lowercase *env* name (`AIRFLOW__core__foo=1`) is ignored, logged only when `as_dict()` runs:
`Ignoring unknown env var 'AIRFLOW__core__foo'` (`parser.py:881-887`).

**`__` in names.** `AIRFLOW__SECTION__KEY__SUB` is **not** nesting: `split("__", 2)` (`parser.py:881`) leaves a literal option name —
observed `AIRFLOW__CORE__EXECUTOR__SUB=nested` → `conf.get("core","executor__sub") == "nested"`. Only two suffixes are structural: team
scoping `AIRFLOW__<TEAM>___<SECTION>__<KEY>` (three `_`, `1138-1141`) and per-key backend kwargs
`AIRFLOW__SECRETS__BACKEND_KWARG__<NAME>` (`47-72`; observed `{'role_id': 'rid'}`).

**Booleans.** `getboolean` is overridden (`parser.py:1467-1479`): lower+strip, drop from the first `#`, accept only `t,true,1` /
`f,false,0` — `yes/no/on/off` are **rejected** (stdlib differs). Observed: `load_examples=no` →
`AirflowConfigException: Failed to convert value to bool. Please check "load_examples" key in "core" section. Current value: "no".`;
`"true # inline"` → `True`; an existing empty value → `Current value: ""`; a missing key → `section/key … not found`. `type: string` does not matter
(`dags_are_paused_at_creation`, `.../config.yml:169-176`, is read with `getboolean` at `models/dag.py:326`).

**Numbers/lists/JSON.** `getint` (`1481-1500`) accepts integral floats (`30.0 → 30`, observed) and surrounding spaces, rejects `3.5`
(`Failed to convert value to int. … Current value: "3.5".`), `None` → `Failed to convert value None to int…`; `getfloat` (`1502-1516`)
is plain `float()`. `getlist(delimiter=",")` (`1518-1536`): `""`→`[]`, items stripped, empty items kept (`" a , b ,, c"` →
`['a','b','','c']`, observed), a `fallback=` list/`None` is returned untouched. `getjson` (`1609-1628`): `""`/`None` → `fallback` (not
parsed), bad JSON → `AirflowConfigException: Unable to parse [core] 'key' as valid json`, else `json.loads`. Also `gettimedelta`
(seconds, `1630-1665`), `getenum` by member name (`1540-1559`), `getenumlist` (skips bad entries with a warning, `1561-1582`),
`getimport` (`1584-1607`), `getsection`'s lossy auto-coercion int→float→`t/true`→`f/false` (no `1/0`, no `yes/no`) (`1975-2023`).

**Empty vs unset.** `key = ` is *found* and returns `""` (`has_option` true), same for `AIRFLOW__…__KEY=` (observed empty line from
`get-value`). `""` then: `getint`/`getboolean` raise, `getlist` → `[]`, `getjson` → fallback. Only an absent key falls through.

**Interpolation.** Stock `ConfigParser`: BasicInterpolation, `strict=True`, `=`/`:` delimiters, indented continuation lines; duplicates
and bare-key lines raise (observed `DuplicateSectionError` and `ParsingError`; `colon_key: v` works; `multi = line1\n  line2` →
`'line1\nline2'`). `%` must be `%%`: observed in-memory `pct_key = 50%` →
`InterpolationSyntaxError: '%' must be followed by '%' or '(', found: '%'` (a stdlib exception, **not** `AirflowConfigException`),
while `raw=True` returns `'50%'`. `raw` re-escapes on output
(`value.replace("%","%%")`, `725-727`), which is why the generated cfg stores `log_filename_template = …{%% if … %%}…`
(`repo:config/airflow.cfg:999`; source `.../config.yml:1087-1096` uses `{%%` because defaults go through `str.format` first,
`parser.py:203-209`). Env values are never interpolated: `AIRFLOW__CORE__DAGS_FOLDER=/tmp/50%` returned `/tmp/50%` verbatim.
`is_template: true` (`config.yml:1087,1095`) marks values whose `{…}` must not be formatted.

**Unknown/deprecated.** Unknown section/key: warning + raise (`1458-1465`); `has_option` is `get` with a sentinel fallback → `False`
(`1736-1765`); `get-value` swallows the exception (`cli/commands/config_command.py:77-81`) and exits 0. Deprecated keys: new→old map at
`parser.py:258-299` (`api.base_url ← webserver.base_url`, `:261`; `database.sql_alchemy_conn ← core.sql_alchemy_conn`, `:298`);
`_resolve_deprecated_lookup` emits `FutureWarning`/`DeprecationWarning` (`1306-1375`, text `1104-1121`). Because env is step 1, an **old
env var beats a new cfg value** (a new env beats the old: `1204-1210`). Observed
`AIRFLOW__WEBSERVER__BASE_URL=http://old airflow config list --show-values` → `base_url = http://old`. Options with
`version_deprecated`/`deprecation_reason` (12 in `config.yml`, e.g. `metrics.otel_host`, `config.yml:1368-1383`) get **no default**
(`parser.py:200-202`) and no read warning (the `deprecated: true` branch at `1332-1338` is unused by core):
`airflow config get-value metrics otel_host` → `section/key [metrics/otel_host] not found in config`, exit 0, despite
`default: "localhost"` in the YAML.

**Deprecated values + import-time validation.** `configuration.py:235-252` + `parser.py:481-516` rewrite `SequentialExecutor` →
`LocalExecutor`, set `os.environ`, emit `FutureWarning`. Observed:
`AIRFLOW__CORE__EXECUTOR=SequentialExecutor airflow config get-value core executor` → `LocalExecutor` + warning. Enums
(`configuration.py:254-273, 400-409`): observed `AIRFLOW__CORE__DAG_IGNORE_FILE_SYNTAX=garbage airflow version` →
`AirflowConfigException: [core] dag_ignore_file_syntax should not be 'garbage'. Possible values: regexp, glob.` (exit 1). Postgres
rewrite (`configuration.py:360-398`): `postgres://…` → `postgresql+psycopg://…` + `FutureWarning`; `postgresql://…` rewritten
silently; the env var is replaced.

## 3. `airflow config list` and `get-value`

`config_command.py:39-65`; flags `cli_config.py:342-371, 951-963, 2021-2051`: `-d/--include-descriptions`, `-e/--include-examples`,
`-s/--include-sources`, `-V/--include-env-vars`, `-c/--comment-out-everything` (there is **no** `--comments`), `-p/--exclude-providers`,
`-a/--defaults`, `--hide-sensitive`, `--show-values`, `--section`, `--color`.

**Values are hidden by default in 3.4**: without `--show-values` every option is `# {key} = ` with an empty value (`parser.py:2040-2082`,
`show_values=False`), and a note goes to stderr:
``Values are hidden by default. Use `--show-values` to display them (may include sensitive data).`` (`config_command.py:43-47`).
Observed `airflow config list 2>/dev/null` — **598 lines, 50 sections** (first/last 20 shown, trailing blank line omitted):

```
[core]
# dags_folder =
# hostname_callable =
# might_contain_dag_callable =
# default_timezone =
# executor =
# mp_start_method =
# mp_forkserver_preload =
# auth_manager =
# simple_auth_manager_users =
# simple_auth_manager_all_admins =
# simple_auth_manager_passwords_file =
# parallelism =
# max_active_tasks_per_dag =
# dags_are_paused_at_creation =
# max_active_runs_per_dag =
# max_consecutive_failed_dag_runs_per_dag =
# load_examples =
# plugins_folder =
# execute_tasks_new_python_interpreter =
…
# host_field =
# offset_field =
# index_patterns =
# index_patterns_callable =
[opensearch_configs]
# http_compress =
# use_ssl =
# verify_certs =
# ssl_assert_hostname =
# ssl_show_warn =
# ca_certs =
[postgres]
# azure_oauth_scope =
[snowflake]
# azure_oauth_scope =
[standard]
# venv_install_method =
[hive]
# default_hive_mapred_queue =
```

Format: section header, then one `# key = ` line per option (trailing space, verified with `cat -A`), **no** blank lines in the plain
listing; `print(code)` adds one newline, so the output ends with a blank line. Section order = description order (25 core sections:
`core, database, logging, metrics, traces, secrets, api, workers, sdk, api_auth, execution_api, lineage, operators, email, smtp, sentry,
scheduler, connection_test, triggerer, kerberos, sensors, dag_processor, state_store, profiling, callbacks`) then provider sections
(`aws…, celery…, common.io, elasticsearch, fab, …, postgres, snowflake, standard, hive`) then cfg-only sections
(`get_sections_including_defaults`, `parser.py:1711-1719`). Key order = `config.yml` file order then cfg-only options
(`get_options_including_defaults`, `1721-1734`) — **not alphabetical**.

`--show-values` prints effective values (env wins), uncomments every non-`None` value, leaves `None` commented, and **does not mask
secrets** unless `--hide-sensitive`:

```
executor = CeleryExecutor
# mp_start_method =
fernet_key = <generated per install>
$ airflow config list --show-values --hide-sensitive | grep -E '^(fernet_key|sql_alchemy_conn|jwt_secret|executor) ='
executor = CeleryExecutor
fernet_key = < hidden >
sql_alchemy_conn = < hidden >
jwt_secret = < hidden >
```

So "commented = default, uncommented = explicit" is **not** 3.4 CLI behaviour (it was 2.x `conf.write`); in 3.4 uncommented ⇔ value
non-`None` **and** `--show-values`.

`-a/--defaults` enables descriptions+examples+env-var lines+`comment_out_everything`+`only_defaults` and drops sources
(`config_command.py:52-60`), still hiding values unless `--show-values`: observed **5223 lines**, starting `[core]$` /
`# The folder where your airflow pipelines live, most likely a$` / `#$`, each option prefixed by its description, `#`,
`# Variable: AIRFLOW__SECTION__KEY`, `#`, then `# key = `. `--defaults --show-values` shows the *defaults*, not the effective config:
`# executor = LocalExecutor`, `# dags_folder = /opt/airflow/dags`, `# fernet_key = `, `# jwt_secret = ` (the two secret defaults are
empty in a fresh process; `_SecretKeys` is only populated by the file-writing path, `configuration.py:67-71, 630-634`). `-c` alone
changes nothing visible (already all commented). `--section core` → 60 lines. `--color=on` pipes through pygments' `IniLexer`
(`config_command.py:63-64`, `utils/cli.py:774-780`); off under `exec -T`.

**`get-value`** (`config_command.py:68-81`) prints `conf.get(section, option)` + `\n` (multi-line values keep their newlines):

```
$ airflow config get-value core executor
CeleryExecutor
$ airflow config get-value dag_processor dag_bundle_config_list
[
{
"name": "dags-folder",
"classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
"kwargs": {}
}
]
$ airflow config get-value core no_such_key_xyz; echo $?
2026-11-19T16:54:58Z [warning  ] section/key [core/no_such_key_xyz] not found in config [airflow._shared.configuration.parser] loc=parser.py:1463
0
```

The not-found warning goes to **stdout** (console handler uses `sys.stdout`, `config_templates/airflow_local_settings.py:76-80`): it
survives `2>/dev/null` and disappears with `>/dev/null`. Exit code is **0** for a missing key and a missing section; only import-time
errors (enum, missing cfg dir) exit 1 with a traceback.

## 4. Keys the compose exercises

Compose env `repo:compose.reference.yaml:58-73,78`, values from `repo:.env:2-4`; effective values observed with `get-value` /
`config list --show-values`:

| key | effective | origin | read when |
|---|---|---|---|
| `core.executor` | `CeleryExecutor` | env `:58` | first `ExecutorLoader` use, `executors/executor_loader.py:198` (per process, per team) |
| `core.auth_manager` | `…fab_auth_manager.FabAuthManager` | env `:59` | API-server app creation, `api_fastapi/app.py:178-216` |
| `database.sql_alchemy_conn` | `postgresql+psycopg://airflow:airflow@postgres/airflow` | env `:60` | import of `airflow.settings`, `settings.py:286-293` (called `:887`) |
| `celery.result_backend` | `db+postgresql+psycopg://airflow:airflow@postgres/airflow` | env `:61`; provider key `providers/celery/provider.yaml:258-272` | celery app build, `providers/celery/.../default_celery.py:135` |
| `celery.broker_url` | `redis://:@redis:6379/0` | env `:62` (`provider.yaml:249-257`, `sensitive: true`) | `default_celery.py:130` |
| `core.fernet_key` | `<generated per install>` | `repo:.env:2` → env `:63` | lazy, cached: `models/crypto.py:153-175` |
| `core.dags_are_paused_at_creation` | `true` | env `:64` | **import time**, class body `models/dag.py:326` |
| `core.load_examples` | `true` | env `:65` | import (`plugins_manager.py:138`) + per-process cache (`dag_processing/bundles/manager.py:106-116`) |
| `core.execution_api_server_url` | `http://airflow-apiserver:8080/execution/` | env `:66` | per call `executors/base_executor.py:53-63` |
| `api_auth.jwt_secret` | `rust-airflow-dev-jwt-secret-1f4b8c2e` | `repo:.env:3` → env `:67` (default `airflow_jwt_secret`) | signer/validator singletons per process, `api_fastapi/auth/managers/base_auth_manager.py:1014-1045` |
| `api_auth.jwt_issuer` | `airflow` | `repo:.env:4` → env `:68` | same |
| `scheduler.enable_health_check` | `true` | env `:73` | scheduler start, `cli/commands/scheduler_command.py:48-49` |
| `core.dags_folder` | `/opt/airflow/dags` | default, `repo:config/airflow.cfg:7` | import of `airflow.settings` (`settings.py:300`); `LocalDagBundle` fallback (`dag_processing/bundles/local.py:35-38`) |
| `logging.base_log_folder` / `logging_level` / `remote_logging` | `/opt/airflow/logs` / `INFO` / `False` | defaults (`repo:config/airflow.cfg:734`) | `config_templates/airflow_local_settings.py:48-52` at import, then `logging_config.py:65-181` per process |
| `dag_processor.dag_bundle_config_list` | one `dags-folder` `LocalDagBundle` | default (`config.yml:3324-3358`, `repo:config/airflow.cfg:2972`) | per-process cache `bundles/manager.py:106-116,157` |
| `sdk.coordinators` / `queue_to_coordinator` / `dag_bundle_to_coordinator` | not set (`getjson(..., fallback={})`) | `config.yml:2203,2260,2273` | task-SDK coordinator manager, `task-sdk/src/airflow/sdk/execution_time/coordinator.py:287-301,391-394` |

Trap: `api_auth.jwt_expiration_time` is read as a **class-body default argument**
`expiration_time_in_seconds: int = conf.getint("api_auth","jwt_expiration_time")` (`.../base_auth_manager.py:1016-1018`) — evaluated
once at import.

## 5. Secrets: Fernet for connections/variables

`get_fernet()` (`models/crypto.py:153-175`) reads `[core] fernet_key` (lookup lowercases, §2): empty → `_NullFernet` (`:47-68`,
`is_encrypted=False`, plaintext, warns `empty cryptography key - values will not be stored encrypted.`); non-empty →
`MultiFernet([Fernet(p) for p in key.split(",")])` (`:171-173`). So **comma-separated multi-key rotation is supported** and
encrypt/rotate use the **first** key (observed: 2 parts, a token from `get_fernet().encrypt` decrypts with key 1 alone,
`is_encrypted=True`). A bad key → `AirflowException("Could not create Fernet object: …")` (`:174-175`). The key is an urlsafe-base64
32-byte Fernet key (observed length 44).

Encrypted columns: `connection.password` / `connection.extra` via `FernetFieldsMixin` (`crypto.py:99-150`, `Connection` at
`models/connection.py:113`) with `is_encrypted` / `is_extra_encrypted` booleans (`crypto.py:102-105`); `get_password`/`get_extra` raise
`ValueError("Can't decrypt encrypted password, FERNET_KEY configuration is missing")` (`crypto.py:107-135`). `variable.val`
(`models/variable.py:93-121`): encrypt on set, `is_encrypted` flag, decrypt failure logs `Can't decrypt _val for key=…` and returns
`None` (no raise). `trigger` and `connection_test_request` are rotated too (`cli/commands/rotate_fernet_key_command.py:31-64`).
`dag_bundle.signed_url_template` uses the key as an itsdangerous `URLSafeSerializer` secret via
`get_mandatory_value("core","fernet_key")` (`models/dagbundle.py:95-113`), so a changed or empty key makes `_unsign_url` return `None`
(all exceptions are swallowed there).

Token = plain `cryptography` Fernet: urlsafe-base64 of `0x80 || uint64-BE timestamp || 16-byte IV || AES-128-CBC(PKCS7) ciphertext ||
HMAC-SHA256`. Observed 5-byte plaintext → 100-char token `gAAAAAB…`. Rust: base64url-decode the 32-byte key, use a `fernet` crate, and
reproduce MultiFernet (try keys in order; encrypt/rotate with key[0]).

Lifecycle: a key is generated only when the cfg file is being created **and** `conf.get("core","fernet_key")` is empty; it patches the
default so the same process and later processes agree (`configuration.py:621-628`). Observed: with `AIRFLOW__CORE__FERNET_KEY` set, the
generated file still has `fernet_key = ` (empty) because `only_defaults=True` writes defaults, not env (`repo:config/airflow.cfg:210`).
`api_auth.jwt_secret` differs: a fresh random 16-byte b64 value is minted at every file creation (`configuration.py:630-634`), e.g.
`repo:config/airflow.cfg:2063 jwt_secret = <generated per db init>`. JWT without a key: `get_signing_key` generates one in memory,
warns and `conf.set`s it (`api_fastapi/auth/tokens.py:555-577`), so a process is self-consistent, but the execution API calls it with
`make_secret_key_if_needed=False` and **fails** with `ValueError: The value api_auth/jwt_secret must be set!`
(`api_fastapi/execution_api/app.py:63-88`); `airflow api-server` pre-generates it (`cli/commands/api_server_command.py:232-234`).

Secrets backends participate only for `sensitive: true` options that declare `<key>_secret` (cfg) or `AIRFLOW__…__<KEY>_SECRET` (env),
via backend `get_config` (`parser.py:810-824, 1180-1187`). Default search path is env-vars then metastore
(`secrets/base_secrets.py:36-39`) but those serve connections/variables, not config. Backend kwargs = `[secrets] backend_kwargs` JSON +
`AIRFLOW__SECRETS__BACKEND_KWARG__*` (`parser.py:729-769`). Verified: `AIRFLOW__CORE__FERNET_KEY_CMD` supplies a sensitive option when
the plain env var is absent; the same `_CMD` on non-sensitive `dags_folder` is ignored.

## 6. Env precedence and the missing-file cases

`repo:config/airflow.cfg` is a **defaults** file (`only_defaults=True`, `configuration.py:640-648`), not a snapshot:
`executor = LocalExecutor` (line 51), `sql_alchemy_conn = sqlite:////opt/airflow/airflow.db` (550), `load_examples = True` (180). Live
values come from `repo:compose.reference.yaml:58-73`. It is never rewritten once it exists (`configuration.py:608` guards on `exists()`),
except by the explicit `airflow config update --fix` command.

```
$ AIRFLOW__CORE__DAGS_FOLDER=/tmp/envwins airflow config get-value core dags_folder
/tmp/envwins                    # cfg says /opt/airflow/dags
$ AIRFLOW__CORE__DAGS_FOLDER= airflow config get-value core dags_folder
                                # empty string wins; no fallback to cfg
$ AIRFLOW__WEBSERVER__BASE_URL=http://old airflow config list --show-values | grep '^base_url'
base_url = http://old           # deprecated old env still beats the new key
```

`AIRFLOW_CONFIG` = `$AIRFLOW_CONFIG` (expanded) else `$AIRFLOW_HOME/airflow.cfg`; a directory →
`IsADirectoryError("Airflow config expected to be a path to the configuration file, but got a directory …")`
(`configuration.py:602-607`). Missing file: parent exists → touch, chmod `0600`, write (`:637-648`); parent missing but under
`AIRFLOW_HOME` → `mkdir(parents=True)` then write (`:611-620`); parent missing outside `AIRFLOW_HOME` → `FileNotFoundError` at startup.
Observed: `FileNotFoundError: Config directory '/tmp/nodir/x' not exists and it is not relative to AIRFLOW_HOME '/opt/airflow'. Please
create this directory first.` (exit 1). The write happens **before** `args.func`, using the already-imported `conf`; the new file is not
re-read in that process (env + defaults continue to apply), only the next process reads it as `airflow.cfg`.

## 7. Traps and open questions

1. INI, not TOML: `=` **and** `:` delimiters, indented continuations, no inline comments (values keep `# …`; only `getboolean` truncates
   it), `strict=True` (duplicate section/option is fatal), bare keys are parse errors, section/key are case-sensitive on disk while
   lookups lowercase.
2. `%` is interpolation in the file **and** in defaults, never in env values: write `%%` and let `InterpolationSyntaxError` (stdlib)
   escape, not your own config error.
3. Env is read per `get()`; cfg/defaults are frozen per process. Order is env > cfg > `_cmd` > `_secret` > defaults > provider
   fallbacks — secrets are 4th, *below* cfg, and need a `_secret` pointer.
4. `__SUB` in an env name is a literal key, not nesting; only `<TEAM>___<SECTION>__<KEY>` and `BACKEND_KWARG__<NAME>` are structural;
   env names are exact uppercase.
5. `type:` in `config.yml` never drives coercion; bools are t/true/1–f/false/0 only; ints accept integral floats; `getlist` keeps
   empty items; `getjson("")` returns the fallback.
6. Warning/error text is user-visible and probably asserted downstream: `Failed to convert value to bool…`, `section/key [x/y] not
   found in config`, `Unable to parse [core] 'k' as valid json`, plus the `FutureWarning`/`DeprecationWarning` texts.
7. `config list` log output goes to **stdout**; a lookup warning inside the listing corrupts the INI. `get-value` for a missing key =
   stdout warning + exit 0; import-time failures = exit 1 + traceback.
8. The init file is defaults-only, `0600`, 196239 bytes with `AIRFLOW_HOME=/tmp/ah1` (196263 in the repo mount with `/opt/airflow`);
   byte-exact reproduction needs the `config.yml` text, `# Variable:` lines, `#` spacer lines, and `json.dumps(indent=4)` + 4-space
   re-indent for multi-line JSON (`parser.py:2072-2080`, cf. `repo:config/airflow.cfg:2972-2979`).
9. Only `--hide-sensitive`/`as_dict` mask secrets; `get-value` returns them raw. `[core] fernet_key`, `[database] sql_alchemy_conn`,
   `[api_auth] jwt_secret`, `[celery] broker_url` are `sensitive: true`.
10. Team-scoped sections (`<team>=<section>`, `parser.py:93-116`) exist but are unused here; don't reject `=` in section names.

Not verified / open: relative `AIRFLOW_CONFIG` (code suggests it writes into the cwd because `Path(".")` exists,
`configuration.py:608-620`); whether any downstream test asserts the exact listing beyond counts (598 / 5223 lines) and byte shape; the
precedence between a provider-metadata default and a `provider_config_fallback_defaults.cfg` default for the same key (same value here);
`trigger`/`connection_test_request` ciphertext (all of `connection`, `variable`, `trigger` are empty in this stack — `select count(*)` =
0); `AIRFLOW__…_SECRET` end-to-end against a real backend (only `_CMD` and the kwarg env scan were exercised).
