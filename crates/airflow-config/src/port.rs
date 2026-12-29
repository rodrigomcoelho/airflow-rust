//! Configuration of Airflow 3.4.0: lookup order and the `config list` output.
//!
//! Sources: `shared/configuration/src/airflow_shared/configuration/parser.py:304-324` (env → cfg
//! → key_cmd → secrets → defaults), `parser.py:1189-1304` (each step),
//! `airflow-core/src/airflow/__main__.py:54-60` (`config list` also writes the cfg when missing).
//!
//! `_cmd` is read for sensitive options only; secrets backends are not ported: a `_secret` option
//! is refused. `airflow.cfg` is read like CPython 3.13's `ConfigParser`: its values and the
//! built-in defaults are interpolated (`BasicInterpolation`), environment values are not. Values
//! from the environment, the file and the defaults then expand `$VAR` and `~` (`expand_env_var`);
//! `_cmd` strings and their output do not.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ffi::{CStr, CString};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock, PoisonError};

use base64::Engine;
use chrono::Utc;

const OPTIONS: &str = include_str!("../assets/options.txt");
const DEFAULTS: &str = include_str!("../assets/defaults.json");
const DEFAULT_CFG: &str = include_str!("../assets/default_cfg.txt");

/// Written to stderr by `airflow config list`; stdout carries the options with hidden values.
pub const LIST_STDERR_HINT: &str = "Values are hidden by default. Use `--show-values` to display them (may include sensitive data).";

/// stdout of `airflow config list` with values hidden, byte for byte.
pub fn list_output() -> &'static str {
    OPTIONS
}

/// `expand_env_var`: `os.path.expanduser(os.path.expandvars(value))`, repeated until stable.
fn expand_env_var(value: &str) -> String {
    let mut current = value.to_string();
    loop {
        let expanded = expand_vars(&expand_user(&current));
        if expanded == current {
            return expanded;
        }
        current = expanded;
    }
}

/// `posixpath.expanduser`: a leading `~` or `~name`.
fn expand_user(value: &str) -> String {
    let Some(rest) = value.strip_prefix('~') else {
        return value.to_string();
    };
    let (name, tail) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
    let home = if name.is_empty() {
        std::env::var("HOME").ok().or_else(|| passwd_home(None))
    } else {
        passwd_home(Some(name))
    };
    let Some(home) = home else {
        return value.to_string();
    };
    let expanded = format!("{}{tail}", home.trim_end_matches('/'));
    if expanded.is_empty() {
        "/".to_string()
    } else {
        expanded
    }
}

/// The home directory of the passwd entry of `name`, or of this process's user.
/// Python's `getpass.getuser()`: the login variables, then the password database, then the uid.
pub fn getuser() -> String {
    ["LOGNAME", "USER", "LNAME", "USERNAME"]
        .iter()
        .find_map(|name| std::env::var(name).ok().filter(|value| !value.is_empty()))
        .or_else(|| passwd_field(None, |entry| entry.pw_name))
        // SAFETY: `getuid` cannot fail.
        .unwrap_or_else(|| unsafe { libc::getuid() }.to_string())
}

fn passwd_home(name: Option<&str>) -> Option<String> {
    passwd_field(name, |entry| entry.pw_dir)
}

fn passwd_field(
    name: Option<&str>,
    field: fn(&libc::passwd) -> *mut libc::c_char,
) -> Option<String> {
    let name = match name {
        Some(name) => Some(CString::new(name).ok()?),
        None => None,
    };
    // SAFETY: all fields of `passwd` are integers and pointers; the call fills it.
    let mut entry: libc::passwd = unsafe { std::mem::zeroed() };
    let mut buffer = vec![0 as libc::c_char; 16 * 1024];
    let mut found = std::ptr::null_mut();
    let (data, length) = (buffer.as_mut_ptr(), buffer.len());
    // SAFETY: the pointers are valid for the call and `length` is the size of `buffer`.
    let status = unsafe {
        match &name {
            Some(name) => libc::getpwnam_r(name.as_ptr(), &mut entry, data, length, &mut found),
            None => libc::getpwuid_r(libc::getuid(), &mut entry, data, length, &mut found),
        }
    };
    if status != 0 || found.is_null() || field(&entry).is_null() {
        return None;
    }
    // SAFETY: on success the field is a C string inside `buffer`, which is still alive.
    let value = unsafe { CStr::from_ptr(field(&entry)) };
    value.to_str().ok().map(str::to_string)
}

fn expand_vars(value: &str) -> String {
    let mut output = String::with_capacity(value.len());
    let mut rest = value;
    while let Some(index) = rest.find('$') {
        output.push_str(&rest[..index]);
        let after = &rest[index + 1..];
        let (name, consumed) = if let Some(body) = after.strip_prefix('{') {
            match body.find('}') {
                Some(end) => (&body[..end], end + 2),
                None => {
                    output.push('$');
                    rest = after;
                    continue;
                }
            }
        } else {
            let len = after
                .chars()
                .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
                .map(char::len_utf8)
                .sum::<usize>();
            if len == 0 {
                output.push('$');
                rest = after;
                continue;
            }
            (&after[..len], len)
        };
        match std::env::var(name) {
            Ok(expanded) => output.push_str(&expanded),
            Err(_) => output.push_str(&rest[index..index + 1 + consumed]),
        }
        rest = &after[consumed..];
    }
    output.push_str(rest);
    output
}

pub fn airflow_home() -> String {
    match std::env::var("AIRFLOW_HOME") {
        Ok(value) => expand_env_var(&value),
        Err(_) => {
            let home = std::env::var("HOME").unwrap_or_default();
            format!("{home}/airflow")
        }
    }
}

fn config_path() -> PathBuf {
    if let Ok(path) = std::env::var("AIRFLOW_CONFIG") {
        return PathBuf::from(expand_env_var(&path));
    }
    PathBuf::from(airflow_home()).join("airflow.cfg")
}

pub fn config_file() -> Option<PathBuf> {
    let path = config_path();
    path.is_file().then_some(path)
}

/// Writes the 3.4.1 default `airflow.cfg` when it does not exist yet
/// (`write_default_airflow_configuration_if_needed` in Airflow's `configuration.py`).
///
/// Existing files are never rewritten, so a rerun preserves user edits and `[rust_ui]`. The new
/// file is mode 0600, like the reference.
pub fn seed_default_config() -> io::Result<()> {
    let path = config_path();
    let home = airflow_home();
    let fernet_configured = ["AIRFLOW__CORE__FERNET_KEY", "AIRFLOW__CORE__FERNET_KEY_CMD"]
        .iter()
        .any(|name| std::env::var(name).is_ok_and(|value| !value.is_empty()));
    write_default_config(&path, &home, fernet_configured)?;
    // A file the reference cannot parse stops the command here, as its import does.
    cfg_values();
    Ok(())
}

fn write_default_config(path: &Path, home: &str, fernet_configured: bool) -> io::Result<()> {
    if path.is_dir() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "Airflow config expected to be a path to the configuration file, but got a directory '{}'.",
                path.display()
            ),
        ));
    }
    if path.exists() {
        return Ok(());
    }
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    if !parent.exists() {
        if !parent.starts_with(Path::new(home)) {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!(
                    "Config directory '{}' not exists and it is not relative to AIRFLOW_HOME '{}'. Please create this directory first.",
                    parent.display(),
                    home
                ),
            ));
        }
        std::fs::create_dir_all(parent)?;
    }
    let fernet_key = if fernet_configured {
        String::new()
    } else {
        generated_key::<32>(&base64::engine::general_purpose::URL_SAFE)?
    };
    let secret_key = generated_key::<16>(&base64::engine::general_purpose::STANDARD)?;
    let jwt_secret = generated_key::<16>(&base64::engine::general_purpose::STANDARD)?;
    let content = render_default_config(home, &fernet_key, &secret_key, &jwt_secret);
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    }
    file.write_all(content.as_bytes())
}

fn generated_key<const N: usize>(engine: &base64::engine::GeneralPurpose) -> io::Result<String> {
    let mut bytes = [0u8; N];
    getrandom::fill(&mut bytes)
        .map_err(|err| io::Error::other(format!("random source unavailable: {err}")))?;
    Ok(engine.encode(bytes))
}

fn render_default_config(
    home: &str,
    fernet_key: &str,
    secret_key: &str,
    jwt_secret: &str,
) -> String {
    DEFAULT_CFG
        .replace("@@AIRFLOW_HOME@@", home)
        .replace("@@FERNET_KEY@@", fernet_key)
        .replace("@@SECRET_KEY@@", secret_key)
        .replace("@@JWT_SECRET@@", jwt_secret)
}

fn defaults() -> &'static serde_json::Value {
    static PARSED: OnceLock<serde_json::Value> = OnceLock::new();
    PARSED.get_or_init(|| serde_json::from_str(DEFAULTS).unwrap_or(serde_json::Value::Null))
}

/// Raw values by section; a section without options is kept, `[DEFAULT]` applies to it too.
type Ini = HashMap<String, HashMap<String, String>>;

/// The parsed file. A file the reference cannot parse ends the process: the reference reads it
/// while it is imported, so none of its processes start.
fn cfg_values() -> &'static Ini {
    static VALUES: OnceLock<Ini> = OnceLock::new();
    VALUES.get_or_init(|| {
        let Some(path) = config_file() else {
            return Ini::new();
        };
        let parsed = match std::fs::read_to_string(&path) {
            Ok(text) => parse_ini(&text),
            Err(err) if err.kind() == io::ErrorKind::InvalidData => Err(err.to_string()),
            // `ConfigParser.read` skips a file it cannot open.
            Err(_) => return Ini::new(),
        };
        parsed.unwrap_or_else(|err| {
            eprintln!("airflow: cannot parse {}: {err}", path.display());
            std::process::exit(1);
        })
    })
}

/// `RawConfigParser._read_inner` with `strict`: a repeated section or option, a line before the
/// first section and a line without a delimiter are errors. A line indented more than the option
/// above it continues its value. The errors do not repeat the line, which can hold a secret.
fn parse_ini(text: &str) -> Result<Ini, String> {
    let mut values = Ini::new();
    let mut seen = HashSet::new();
    let mut section: Option<String> = None;
    let mut current: Option<String> = None;
    let mut indent_level = 0;
    let mut blank_lines = 0;
    for (number, line) in (1..).zip(text.lines()) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            blank_lines += 1;
            continue;
        }
        if trimmed.starts_with(['#', ';']) {
            continue;
        }
        let indent = line.len() - line.trim_start().len();
        if indent > indent_level
            && let Some(existing) = section
                .as_ref()
                .zip(current.as_ref())
                .and_then(|(section, key)| values.get_mut(section)?.get_mut(key))
        {
            existing.extend(std::iter::repeat_n('\n', blank_lines + 1));
            existing.push_str(trimmed);
            blank_lines = 0;
            continue;
        }
        blank_lines = 0;
        indent_level = indent;
        // `\[(?P<header>.+)\]`, matched at the start: text after the last `]` is ignored.
        let header = trimmed
            .strip_prefix('[')
            .and_then(|rest| rest.rsplit_once(']'))
            .map(|(name, _)| name)
            .filter(|name| !name.is_empty());
        if let Some(name) = header {
            // `[DEFAULT]` may be repeated; its options may not.
            if name != "DEFAULT" && !seen.insert(name) {
                return Err(format!("line {number}: section '{name}' already exists"));
            }
            values.entry(name.to_string()).or_default();
            section = Some(name.to_string());
            current = None;
            continue;
        }
        let Some(section) = &section else {
            return Err(format!(
                "line {number}: there is no section header before it"
            ));
        };
        let (key, value) = trimmed
            .split_once(['=', ':'])
            .map(|(key, value)| (key.trim_end(), value.trim_start()))
            .filter(|(key, _)| !key.is_empty())
            .ok_or_else(|| format!("line {number}: not a section header nor 'name = value'"))?;
        let options = values.entry(section.clone()).or_default();
        if options.insert(key.to_string(), value.to_string()).is_some() {
            return Err(format!(
                "line {number}: option '{key}' in section '{section}' already exists"
            ));
        }
        current = Some(key.to_string());
    }
    // `_join_multiline_values` strips the end of each value.
    for value in values.values_mut().flat_map(HashMap::values_mut) {
        value.truncate(value.trim_end().len());
    }
    Ok(values)
}

/// `RawConfigParser.get(raw=True)`: the section's value, else `[DEFAULT]`'s. A section that is
/// not in the file has nothing, not even the `[DEFAULT]` values (`has_option`).
fn raw_value<'a>(ini: &'a Ini, section: &str, key: &str) -> Option<&'a str> {
    ini.get(section)?
        .get(key)
        .or_else(|| ini.get("DEFAULT")?.get(key))
        .map(String::as_str)
}

/// `BasicInterpolation._interpolate_some`: `%%` is `%`, `%(name)s` is the raw value `lookup`
/// gives for `name` (case kept), interpolated in turn, and any other `%` is an error. The errors
/// do not repeat the value, which can be a secret.
fn interpolate<'a>(
    value: &str,
    lookup: &impl Fn(&str) -> Option<&'a str>,
    output: &mut String,
    depth: u8,
) -> Result<(), &'static str> {
    // `MAX_INTERPOLATION_DEPTH`
    if depth > 10 {
        return Err("%(name)s references nest more than 10 deep");
    }
    let mut rest = value;
    while let Some(index) = rest.find('%') {
        output.push_str(&rest[..index]);
        rest = &rest[index + 1..];
        if let Some(after) = rest.strip_prefix('%') {
            output.push('%');
            rest = after;
            continue;
        }
        // `%\(([^)]+)\)s`
        let (name, after) = rest
            .strip_prefix('(')
            .and_then(|body| body.split_once(')'))
            .filter(|(name, _)| !name.is_empty())
            .and_then(|(name, after)| Some((name, after.strip_prefix('s')?)))
            .ok_or("'%' must be followed by '%' or '(name)s'; write '%%' for a percent sign")?;
        let referenced = lookup(name)
            .ok_or("a %(name)s reference names no option of this section or of [DEFAULT]")?;
        if referenced.contains('%') {
            interpolate(referenced, lookup, output, depth + 1)?;
        } else {
            output.push_str(referenced);
        }
        rest = after;
    }
    output.push_str(rest);
    Ok(())
}

/// `ConfigParser.get` on the parsed file.
fn read_ini(ini: &Ini, section: &str, key: &str) -> Result<Option<String>, &'static str> {
    let Some(raw) = raw_value(ini, section, key) else {
        return Ok(None);
    };
    let mut output = String::with_capacity(raw.len());
    let lookup = |name: &str| raw_value(ini, section, name);
    interpolate(raw, &lookup, &mut output, 1)?;
    Ok(Some(output))
}

/// A built-in default, interpolated as the reference's defaults parser does. No default refers to
/// another option.
fn default_text(text: &str) -> Result<String, &'static str> {
    let mut output = String::with_capacity(text.len());
    interpolate(text, &|_| None, &mut output, 1)?;
    Ok(output)
}

fn env_name(section: &str, key: &str) -> String {
    format!(
        "AIRFLOW__{}__{}",
        section.to_uppercase(),
        key.to_uppercase()
    )
}

fn expand_with(value: &str, home: &str) -> String {
    value.replace("{AIRFLOW_HOME}", home)
}

fn expand(value: &str) -> String {
    expand_with(value, &airflow_home())
}

/// `sensitive_config_values` of 3.4.1: the only options whose `_cmd`/`_secret` variants are read.
const SENSITIVE: [(&str, &str); 20] = [
    ("api", "secret_key"),
    ("api_auth", "jwt_secret"),
    ("celery", "broker_url"),
    ("celery", "flower_basic_auth"),
    ("celery", "result_backend"),
    ("celery_broker_transport_options", "sentinel_kwargs"),
    ("celery_result_backend_transport_options", "sentinel_kwargs"),
    ("core", "asset_manager_kwargs"),
    ("core", "fernet_key"),
    ("core", "sql_alchemy_conn"),
    ("database", "sql_alchemy_conn"),
    ("database", "sql_alchemy_conn_async"),
    ("database", "sql_alchemy_engine_args"),
    ("logging", "remote_task_handler_kwargs"),
    ("opensearch", "password"),
    ("opensearch", "username"),
    ("secrets", "backend_kwargs"),
    ("sentry", "sentry_dsn"),
    ("webserver", "secret_key"),
    ("workers", "secrets_backend_kwargs"),
];

/// The pre-3.0 section of a sensitive option that moved.
fn old_section(section: &str, key: &str) -> Option<&'static str> {
    match (section, key) {
        ("database", "sql_alchemy_conn") => Some("core"),
        ("api", "secret_key") => Some("webserver"),
        _ => None,
    }
}

/// Value of `[section] key`, or `None` when the option is unknown.
///
/// Order: env → `airflow.cfg` → defaults; sensitive options also read `_cmd`/`_secret` (see
/// [`sensitive`]).
///
/// When [`try_get`] fails, the reference raises, and any fallback would use another value, key or
/// database than the one configured: the process ends with the message, unless
/// [`serve_requests`] was called.
///
/// # Panics
/// When [`try_get`] fails after [`serve_requests`]: the request fails, not the server.
pub fn get(section: &str, key: &str) -> Option<String> {
    try_get(section, key).unwrap_or_else(|err| {
        if SERVING.load(Ordering::Relaxed) {
            panic!("{err}");
        }
        eprintln!("airflow: {err}");
        std::process::exit(1);
    })
}

static SERVING: AtomicBool = AtomicBool::new(false);

/// From here on a value [`get`] cannot read panics. For a server that answers a panicking request
/// with a 500.
pub fn serve_requests() {
    SERVING.store(true, Ordering::Relaxed);
}

/// [`get`] for a caller that reports the error: a `%` in `airflow.cfg` that cannot be
/// interpolated, or the `_cmd`/`_secret` of a sensitive option that cannot be resolved.
pub fn try_get(section: &str, key: &str) -> Result<Option<String>, String> {
    let section = section.to_lowercase();
    let key = key.to_lowercase();
    let section = section.as_str();
    let key = key.as_str();
    let configured = if SENSITIVE.contains(&(section, key)) {
        lookup(section, key)?
    } else {
        match std::env::var(env_name(section, key)) {
            Ok(value) => Some(expand_env_var(&value)),
            Err(_) => file_value(section, key)?,
        }
    };
    if configured.is_some() {
        return Ok(configured);
    }
    let Some(option) = defaults().get(section).and_then(|options| options.get(key)) else {
        return Ok(None);
    };
    Ok(Some(match option.get("default") {
        // Template placeholders of options the reference leaves empty by default.
        Some(serde_json::Value::String(text))
            if text == "{FERNET_KEY}" || text == "{JWT_SECRET_KEY}" =>
        {
            String::new()
        }
        Some(serde_json::Value::String(text)) => expand_env_var(&expand(
            &default_text(text)
                .map_err(|why| format!("bad default of [{section}] {key}: {why}"))?,
        )),
        Some(serde_json::Value::Null) | None => String::new(),
        Some(other) => other.to_string(),
    }))
}

/// The configured value of a sensitive option, `None` when only the default applies.
///
/// Order (`airflow_shared/configuration/parser.py:305-330`): environment value, environment
/// `_cmd`, environment `_secret`, `airflow.cfg` value, `airflow.cfg` `_cmd`, `airflow.cfg`
/// `_secret`; each step tries the option's old name after the new one.
fn lookup(section: &str, key: &str) -> Result<Option<String>, String> {
    let names = || std::iter::once(section).chain(old_section(section, key));
    let cmd_key = format!("{key}_cmd");
    let secret_key = format!("{key}_secret");
    let env = |section: &str, name: &str| std::env::var(env_name(section, name)).ok();
    for section in names() {
        if let Some(value) = env(section, key) {
            return Ok(Some(expand_env_var(&value)));
        }
        if let Some(command) = env(section, &cmd_key) {
            return command_value(section, &cmd_key, &command).map(Some);
        }
        if env(section, &secret_key).is_some() {
            return Err(no_secrets_backend(section, &secret_key));
        }
    }
    for section in names() {
        if let Some(value) = file_value(section, key)? {
            return Ok(Some(value));
        }
    }
    for section in names() {
        if let Some(command) = interpolated(section, &cmd_key)? {
            return command_value(section, &cmd_key, &command).map(Some);
        }
    }
    for section in names() {
        if raw_value(cfg_values(), section, &secret_key).is_some() {
            return Err(no_secrets_backend(section, &secret_key));
        }
    }
    Ok(None)
}

/// A value from `airflow.cfg` only: no environment, no defaults.
fn file_value(section: &str, key: &str) -> Result<Option<String>, String> {
    Ok(interpolated(section, key)?.map(|value| expand_env_var(&value)))
}

/// [`file_value`] before `$VAR` and `~` expansion, as a `_cmd` string is run.
fn interpolated(section: &str, key: &str) -> Result<Option<String>, String> {
    read_ini(cfg_values(), section, key)
        .map_err(|why| format!("cannot read [{section}] {key} from airflow.cfg: {why}"))
}

/// Where [`get`] reads `[section] key` from: `"environment"`, `"airflow.cfg"` or `"default"`.
/// `None` when the option is unknown. For an error that must say why a value is what it is.
pub fn source(section: &str, key: &str) -> Option<&'static str> {
    let section = section.to_lowercase();
    let key = key.to_lowercase();
    if std::env::var(env_name(&section, &key)).is_ok() {
        return Some("environment");
    }
    if raw_value(cfg_values(), &section, &key).is_some() {
        return Some("airflow.cfg");
    }
    defaults().get(&section)?.get(&key)?;
    Some("default")
}

/// `conf.getboolean` (`airflow_shared/configuration/parser.py`): `t`/`true`/`1` and
/// `f`/`false`/`0`, in any case and with an inline `#` comment. Any other value is `None`; the
/// reference raises for it.
pub fn parse_bool(value: &str) -> Option<bool> {
    let value = value.split('#').next().unwrap_or_default();
    match value.trim().to_lowercase().as_str() {
        "t" | "true" | "1" => Some(true),
        "f" | "false" | "0" => Some(false),
        _ => None,
    }
}

/// `[core] multi_team`. A value the reference rejects counts as on, so a typo cannot turn off the
/// team isolation that depends on it.
pub fn multi_team() -> bool {
    get("core", "multi_team").is_some_and(|value| parse_bool(&value).unwrap_or(true))
}

/// A configured secret, or `None` when the option is missing, empty or still the value the config
/// template leaves in place. Upstream expands those placeholders to a generated or empty value;
/// returning the literal would make the secret a public constant.
pub fn secret(section: &str, key: &str) -> Option<String> {
    get(section, key)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty() && !is_placeholder(value))
}

/// The Redis broker for the scheduler and worker: the service's `RUST_*` override first, then
/// `[celery] broker_url` with Airflow's `_cmd`/`_secret` variants, then `fallback`.
///
/// A broker that is not Redis is an error: the Rust services speak the Redis transport only. The
/// error never repeats the URL, which can carry a password.
pub fn celery_broker_url(override_var: &str, fallback: &str) -> Result<String, String> {
    let non_empty = |value: String| {
        let value = value.trim().to_string();
        (!value.is_empty()).then_some(value)
    };
    let url = std::env::var(override_var)
        .ok()
        .and_then(non_empty)
        .or(sensitive("celery", "broker_url")?)
        .unwrap_or_else(|| fallback.to_string());
    validate_redis_broker(&url)?;
    Ok(url)
}

/// A sensitive option with `_cmd`/`_secret` resolved, trimmed, for callers that apply their own
/// default and report the error. A `_cmd` that fails and a `_secret` that cannot be resolved are
/// errors: the reference raises and the service stops.
pub fn sensitive(section: &str, key: &str) -> Result<Option<String>, String> {
    Ok(lookup(&section.to_lowercase(), &key.to_lowercase())?
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty()))
}

fn no_secrets_backend(section: &str, key: &str) -> String {
    format!("[{section}] {key} is set but no secrets backend is configured; set the value directly")
}

/// `_get_cmd_option`: `shlex.split` and run the words directly (no shell), stdout is the value.
/// A successful result is kept for the process: keys are read once per decrypted row.
fn command_value(section: &str, key: &str, command: &str) -> Result<String, String> {
    static CACHE: Mutex<BTreeMap<String, String>> = Mutex::new(BTreeMap::new());
    let cache = || CACHE.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(value) = cache().get(command) {
        return Ok(value.clone());
    }
    let words =
        shlex_split(command).map_err(|err| format!("cannot parse [{section}] {key}: {err}"))?;
    let Some((program, args)) = words.split_first() else {
        return Err(format!("[{section}] {key} is empty"));
    };
    let output = std::process::Command::new(program)
        .args(args)
        .output()
        .map_err(|err| format!("cannot run [{section}] {key}: {err}"))?;
    if !output.status.success() {
        // The command may have printed a secret: only the exit status is reported.
        return Err(format!("[{section}] {key} exited with {}", output.status));
    }
    let value = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if value.is_empty() {
        return Err(format!("[{section}] {key} printed an empty value"));
    }
    cache().insert(command.to_string(), value.clone());
    Ok(value)
}

/// POSIX `shlex.split`: whitespace separates words, quotes group, a backslash escapes.
fn shlex_split(command: &str) -> Result<Vec<String>, String> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut in_word = false;
    let mut chars = command.chars();
    while let Some(next) = chars.next() {
        match next {
            '\\' => {
                in_word = true;
                match chars.next() {
                    Some(escaped) => word.push(escaped),
                    None => return Err("no escaped character".into()),
                }
            }
            '\'' => {
                in_word = true;
                loop {
                    match chars.next() {
                        Some('\'') => break,
                        Some(c) => word.push(c),
                        None => return Err("no closing quotation".into()),
                    }
                }
            }
            '"' => {
                in_word = true;
                loop {
                    match chars.next() {
                        Some('"') => break,
                        Some('\\') => match chars.next() {
                            // Python's shlex escapes only the quote and the backslash here.
                            Some(c @ ('"' | '\\')) => word.push(c),
                            Some(c) => {
                                word.push('\\');
                                word.push(c);
                            }
                            None => return Err("no escaped character".into()),
                        },
                        Some(c) => word.push(c),
                        None => return Err("no closing quotation".into()),
                    }
                }
            }
            c if c.is_whitespace() => {
                if in_word {
                    words.push(std::mem::take(&mut word));
                    in_word = false;
                }
            }
            c => {
                in_word = true;
                word.push(c);
            }
        }
    }
    if in_word {
        words.push(word);
    }
    Ok(words)
}

/// Whether the Rust services can use this broker URL. `redis://` and `rediss://` (TLS) are
/// accepted; everything else is refused at start.
pub fn validate_redis_broker(url: &str) -> Result<(), String> {
    let scheme = url
        .split_once("://")
        .map(|(scheme, _)| scheme.to_ascii_lowercase())
        .unwrap_or_default();
    match scheme.as_str() {
        "redis" | "rediss" => {}
        "" => {
            return Err(format!(
                "the broker URL is not a Redis URL (no scheme); expected redis://host:port/db ({})",
                redact_broker(url)
            ));
        }
        other => {
            return Err(format!(
                "unsupported Celery broker scheme '{other}': the Rust scheduler and worker speak \
                 Redis only. Set [celery] broker_url or RUST_*_REDIS_URL to a Redis broker."
            ));
        }
    }
    refuse_ssl_parameters(url)
}

/// 3.4.1 applies `ssl_*` query parameters of the broker URL; the Rust client would drop them and
/// trust the system CAs instead. Only known names are printed: the text after a `?` can be part
/// of a badly encoded password.
fn refuse_ssl_parameters(url: &str) -> Result<(), String> {
    const KNOWN: [&str; 7] = [
        "ssl_ca_certs",
        "ssl_ca_data",
        "ssl_ca_path",
        "ssl_cert_reqs",
        "ssl_certfile",
        "ssl_check_hostname",
        "ssl_keyfile",
    ];
    let query = url.split_once('?').map_or("", |(_, query)| query);
    let query = query.split_once('#').map_or(query, |(query, _)| query);
    let mut names: Vec<&str> = form_urlencoded::parse(query.as_bytes())
        .filter(|(name, _)| name.to_ascii_lowercase().starts_with("ssl_"))
        .map(|(name, _)| {
            let known = KNOWN.iter().find(|known| name.eq_ignore_ascii_case(known));
            known.copied().unwrap_or("ssl_*")
        })
        .collect();
    if names.is_empty() {
        return Ok(());
    }
    names.sort_unstable();
    names.dedup();
    Err(format!(
        "the broker URL sets {}: TLS parameters in the URL are not supported. Remove them and use \
         the [celery] ssl_active, ssl_cacert, ssl_cert, ssl_key and ssl_mutual_tls options",
        names.join(", ")
    ))
}

/// A broker URL with the password replaced, for messages that must show it at all.
fn redact_broker(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return "<redacted>".to_string();
    };
    let (authority, tail) = rest.split_once('/').unwrap_or((rest, ""));
    let authority = match authority.rsplit_once('@') {
        Some((userinfo, host)) => {
            let user = userinfo.split_once(':').map_or("", |(user, _)| user);
            format!("{user}:***@{host}")
        }
        None => authority.to_string(),
    };
    if tail.is_empty() {
        format!("{scheme}://{authority}")
    } else {
        format!("{scheme}://{authority}/{tail}")
    }
}

fn is_placeholder(value: &str) -> bool {
    matches!(value, "{JWT_SECRET_KEY}" | "{SECRET_KEY}" | "{FERNET_KEY}")
}

/// Line structlog writes when an option is missing; it goes to stdout, not stderr, and the
/// command still exits 0 (`airflow config get-value core does_not_exist`).
pub fn missing_line(section: &str, key: &str) -> String {
    // Python lowers the names before lookup and prints the lowered form; `İ` becomes `i̇`.
    let section = section.to_lowercase();
    let key = key.to_lowercase();
    format!(
        "{} [warning  ] section/key [{section}/{key}] not found in config [airflow._shared.configuration.parser] loc=parser.py:1463\n",
        Utc::now().format("%Y-%m-%dT%H:%M:%S%.6fZ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::AtomicUsize;

    static NEXT_TEMP: AtomicUsize = AtomicUsize::new(0);

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            let path = std::env::temp_dir().join(format!(
                "airflow-config-{tag}-{}-{}",
                std::process::id(),
                NEXT_TEMP.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn list_has_50_sections_and_600_lines() {
        let text = list_output();
        assert_eq!(text.lines().count(), 600);
        assert_eq!(text.lines().filter(|l| l.starts_with('[')).count(), 50);
    }

    #[test]
    fn ini_parser_keeps_sections_and_values() {
        let map = parse_ini(
            "[core]\nexecutor = CeleryExecutor\n# x = 1\n[smtp]\nsmtp_port = 25\n[rust_ui]\nmode = react\n",
        ).unwrap();
        assert_eq!(raw_value(&map, "core", "executor"), Some("CeleryExecutor"));
        assert_eq!(raw_value(&map, "rust_ui", "mode"), Some("react"));
        assert_eq!(map.values().map(HashMap::len).sum::<usize>(), 3);
    }

    #[test]
    fn defaults_expand_airflow_home() {
        assert_eq!(
            defaults()["core"]["dags_folder"]["default"].as_str(),
            Some("{AIRFLOW_HOME}/dags")
        );
        assert_eq!(
            expand_with("{AIRFLOW_HOME}/dags", "/opt/airflow"),
            "/opt/airflow/dags"
        );
    }

    #[test]
    fn names_are_lowered_like_python() {
        assert!(missing_line("İstanbul", "executor").contains("[i̇stanbul/executor]"));
    }

    #[test]
    fn booleans_parse_like_the_reference() {
        for value in ["t", "T", "true", " True ", "1", "true # on"] {
            assert_eq!(parse_bool(value), Some(true), "{value:?}");
        }
        for value in ["f", "false", "FALSE", "0", "false # true"] {
            assert_eq!(parse_bool(value), Some(false), "{value:?}");
        }
        for value in ["", "yes", "y", "on", "no", "off", "# true"] {
            assert_eq!(parse_bool(value), None, "{value:?}");
        }
    }

    #[test]
    fn unknown_option_is_none() {
        assert_eq!(get("core", "does_not_exist"), None);
    }

    #[test]
    fn shlex_splits_like_python() {
        assert_eq!(shlex_split("printf 'a b'").unwrap(), ["printf", "a b"]);
        // Inside double quotes only the quote and the backslash are escapes.
        assert_eq!(
            shlex_split(r#"cmd "a\$b" c\ d"#).unwrap(),
            ["cmd", r"a\$b", "c d"]
        );
        assert_eq!(shlex_split("a\\ b").unwrap(), ["a b"]);
        assert!(shlex_split("'open").is_err());
        assert!(shlex_split("\\").is_err());
    }

    #[test]
    fn template_placeholders_are_not_secrets() {
        for value in ["{JWT_SECRET_KEY}", "{SECRET_KEY}", "{FERNET_KEY}"] {
            assert!(is_placeholder(value));
        }
        assert!(!is_placeholder("hunter2"));
        assert!(!is_placeholder(""));
    }

    #[test]
    fn default_cfg_template_matches_the_reference_shape() {
        assert_eq!(DEFAULT_CFG.lines().count(), 5276);
        assert_eq!(
            DEFAULT_CFG.lines().filter(|l| l.starts_with('[')).count(),
            50
        );
        assert_eq!(DEFAULT_CFG.matches("@@AIRFLOW_HOME@@").count(), 6);
        for marker in ["@@FERNET_KEY@@", "@@SECRET_KEY@@", "@@JWT_SECRET@@"] {
            assert_eq!(DEFAULT_CFG.matches(marker).count(), 1, "{marker}");
        }
        assert!(DEFAULT_CFG.contains("\npending_partitioned_dag_run_timeout = {}\n"));
        assert!(DEFAULT_CFG.contains("# Example: pending_partitioned_dag_run_timeout = {\"daily_sales\": 3600, \"hourly_inventory\": 900}\n"));
        assert!(DEFAULT_CFG.contains(
            "Secret key to encrypt connection passwords, variables and trigger kwargs in the db"
        ));
    }

    #[test]
    fn rendered_cfg_expands_home_and_secrets() {
        let text = render_default_config("/tmp/ah", "fernet-key", "secret-key", "jwt-key");
        assert!(!text.contains("@@"));
        assert!(text.contains("dags_folder = /tmp/ah/dags\n"));
        assert!(text.contains("sql_alchemy_conn = sqlite:////tmp/ah/airflow.db\n"));
        assert!(text.contains("plugins_folder = /tmp/ah/plugins\n"));
        assert!(text.contains("base_log_folder = /tmp/ah/logs\n"));
        assert!(
            text.contains(
                "dag_processor_child_process_log_directory = /tmp/ah/logs/dag_processor\n"
            )
        );
        assert!(text.contains("config_file = /tmp/ah/webserver_config.py\n"));
        assert!(text.contains("fernet_key = fernet-key\n"));
        assert!(text.contains("secret_key = secret-key\n"));
        assert!(text.contains("jwt_secret = jwt-key\n"));
        assert!(text.contains("\"pod_template_file\": \"/opt/airflow/pod_templates/java.yaml\""));
    }

    #[test]
    fn seed_writes_default_cfg_with_generated_secrets() {
        let temp = TempDir::new("seed");
        let home = temp.0.join("home");
        let path = home.join("config").join("airflow.cfg");
        write_default_config(&path, home.to_str().unwrap(), false).unwrap();
        let text = fs::read_to_string(&path).unwrap();
        assert_eq!(text.lines().count(), 5276);
        assert!(text.contains(&format!("dags_folder = {}/dags\n", home.display())));
        let fernet = value_of(&text, "fernet_key").unwrap();
        let secret = value_of(&text, "secret_key").unwrap();
        let jwt = value_of(&text, "jwt_secret").unwrap();
        assert_eq!(fernet.len(), 44);
        assert!(fernet.ends_with('='));
        assert!(
            fernet
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_=".contains(&b))
        );
        assert_eq!(secret.len(), 24);
        assert!(secret.ends_with("=="));
        assert_eq!(jwt.len(), 24);
        assert!(jwt.ends_with("=="));
        assert_ne!(secret, jwt);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }

    #[test]
    fn seed_leaves_fernet_key_empty_when_env_sets_it() {
        let temp = TempDir::new("fernet");
        let path = temp.0.join("airflow.cfg");
        write_default_config(&path, "/opt/testhome", true).unwrap();
        let text = fs::read_to_string(&path).unwrap();
        assert!(text.contains("fernet_key = \n"));
        assert!(!value_of(&text, "secret_key").unwrap().is_empty());
        assert!(!value_of(&text, "jwt_secret").unwrap().is_empty());
    }

    #[test]
    fn seed_preserves_an_existing_file_including_rust_ui() {
        let temp = TempDir::new("existing");
        let path = temp.0.join("airflow.cfg");
        let existing = "[core]\nfernet_key = custom\n\n[rust_ui]\nmode = react\n";
        fs::write(&path, existing).unwrap();
        write_default_config(&path, "/opt/testhome", false).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), existing);
    }

    #[test]
    fn seed_creates_missing_parents_under_airflow_home() {
        let temp = TempDir::new("parents");
        let home = temp.0.join("home");
        let path = home.join("nested").join("config").join("airflow.cfg");
        write_default_config(&path, home.to_str().unwrap(), true).unwrap();
        assert!(path.is_file());
        assert!(path.parent().unwrap().is_dir());
    }

    #[test]
    fn seed_rejects_missing_parent_outside_airflow_home() {
        let temp = TempDir::new("outside");
        let home = temp.0.join("home");
        fs::create_dir_all(&home).unwrap();
        let path = temp.0.join("other").join("airflow.cfg");
        let err = write_default_config(&path, home.to_str().unwrap(), true).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
        assert!(err.to_string().contains("not relative to AIRFLOW_HOME"));
        assert!(!path.exists());
    }

    #[test]
    fn seed_rejects_a_directory_config_path() {
        let temp = TempDir::new("dir");
        let path = temp.0.join("airflow.cfg");
        fs::create_dir_all(&path).unwrap();
        let err = write_default_config(&path, temp.0.to_str().unwrap(), true).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(err.to_string().contains("got a directory"));
    }

    #[test]
    fn env_expansion_matches_expanduser_expandvars() {
        let home = std::env::var("HOME").unwrap();
        assert_eq!(expand_user("~/x"), format!("{home}/x"));
        assert_eq!(expand_vars("$HOME/x"), format!("{home}/x"));
        assert_eq!(expand_vars("${HOME}/x"), format!("{home}/x"));
        assert_eq!(
            expand_vars("$AIRFLOW_CONFIG_DOES_NOT_EXIST/x"),
            "$AIRFLOW_CONFIG_DOES_NOT_EXIST/x"
        );
        assert_eq!(expand_env_var("~/airflow"), format!("{home}/airflow"));
    }

    fn value_of(text: &str, key: &str) -> Option<String> {
        let prefix = format!("{key} = ");
        text.lines()
            .find_map(|line| line.strip_prefix(&prefix).map(str::to_string))
    }

    // Expected values and errors: CPython 3.13 `ConfigParser()` with the case-preserving
    // `optionxform` of Airflow 3.4.1.
    fn read(text: &str, key: &str) -> Result<Option<String>, &'static str> {
        read_ini(&parse_ini(text).unwrap(), "s", key)
    }

    fn value(text: &str, key: &str) -> String {
        read(text, key).unwrap().unwrap()
    }

    #[test]
    fn values_and_delimiters_match_python_configparser() {
        let text = "[s]\ncolon: a=b\nequals = c:d\nescaped = p%%40ss %%(asctime)s\nUpper = x\n";
        assert_eq!(value(text, "colon"), "a=b");
        assert_eq!(value(text, "equals"), "c:d");
        assert_eq!(value(text, "escaped"), "p%40ss %(asctime)s");
        assert_eq!(value(text, "Upper"), "x");
        assert_eq!(read(text, "upper"), Ok(None));
    }

    #[test]
    fn references_search_the_section_then_default() {
        let text = "[DEFAULT]\nbase = d\nlocal = from-default\nlate = %(local)s\n\
                    [s]\nlocal = l\nref = %(local)s/%(base)s\nnested = <%(ref)s>\n\
                    pct = %%x\nvia = %(pct)s\nCamel = c\ncased = %(Camel)s\n\
                    lines = a\n  b\njoined = %(lines)s\n[other]\nonly = o\n";
        assert_eq!(value(text, "ref"), "l/d");
        assert_eq!(value(text, "nested"), "<l/d>");
        assert_eq!(value(text, "via"), "%x");
        assert_eq!(value(text, "cased"), "c");
        assert_eq!(value(text, "joined"), "a\nb");
        // A `[DEFAULT]` value is an option of each section of the file and is expanded there.
        assert_eq!(value(text, "base"), "d");
        assert_eq!(value(text, "late"), "l");
        let ini = parse_ini(text).unwrap();
        assert_eq!(
            read_ini(&ini, "other", "late"),
            Ok(Some("from-default".into()))
        );
        assert_eq!(read_ini(&ini, "absent", "base"), Ok(None));
        assert_eq!(
            read_ini(
                &parse_ini("[DEFAULT]\nx = 1\n[empty]\n").unwrap(),
                "empty",
                "x"
            ),
            Ok(Some("1".into()))
        );
    }

    #[test]
    fn bad_references_and_lone_percents_are_errors() {
        for bad in [
            "50%",
            "a%b",
            "%(x",
            "%(x)",
            "%(x)d",
            "%()s",
            "%(a))s",
            "%(missing)s",
            "%(camel)s",
            "%(only)s",
            "%(dags_folder)s",
            "%(k)s",
            "%(broken)s",
        ] {
            let text =
                format!("[s]\nx = 1\nCamel = c\nbroken = 1%\nk = {bad}\n[other]\nonly = o\n");
            assert!(read(&text, "k").is_err(), "{bad}");
            // Only a read of the bad option fails.
            assert_eq!(value(&text, "x"), "1");
        }
    }

    #[test]
    fn files_the_reference_refuses_are_errors() {
        for bad in [
            "x = 1\n[s]\n",
            "[s]\njunk\n",
            "[s]\n= 1\n",
            "[]\n",
            "[s]\nx = 1\nx = 2\n",
            "[s]\n[t]\n[s]\n",
            "[DEFAULT]\nx = 1\n[DEFAULT]\nx = 2\n",
        ] {
            assert!(parse_ini(bad).is_err(), "{bad:?}");
        }
        let text = "[DEFAULT]\na = 1\n[DEFAULT]\nb = 2\n[s] tail\n  x = 1\n  X = 2\ny = 3\n  [t]\n";
        assert_eq!(value(text, "x"), "1");
        assert_eq!(value(text, "X"), "2");
        assert_eq!(value(text, "y"), "3\n[t]");
        assert_eq!(value(text, "b"), "2");
        assert_eq!(value("[s]\nk =\n  a\n\n\n  b\n\n", "k"), "\na\n\n\nb");
    }

    #[test]
    fn variables_and_users_expand_like_posixpath() {
        let home = std::env::var("HOME").unwrap();
        assert_eq!(
            expand_env_var("$HOME/a:${HOME}"),
            format!("{home}/a:{home}")
        );
        assert_eq!(expand_env_var("~/a"), format!("{home}/a"));
        for kept in [
            "$NOT_SET_ANYWHERE ${NOT_SET_ANYWHERE} ${} $ ${x",
            "a~b",
            "~no-such-user/a",
        ] {
            assert_eq!(expand_env_var(kept), kept);
        }
        assert_eq!(passwd_home(Some("root")), Some(expand_env_var("~root")));
    }

    #[test]
    fn references_nest_at_most_ten_deep() {
        let chain = |length: usize| {
            let mut text = "[s]\n".to_string();
            for index in 0..length {
                text.push_str(&format!("k{index} = %(k{})s\n", index + 1));
            }
            text.push_str(&format!("k{length} = end\n"));
            read(&text, "k0")
        };
        assert_eq!(chain(10), Ok(Some("end".into())));
        assert!(chain(11).is_err());
    }

    #[test]
    fn every_built_in_default_and_the_seeded_file_interpolate() {
        for (section, options) in defaults().as_object().unwrap() {
            for (key, option) in options.as_object().unwrap() {
                if let Some(text) = option["default"].as_str() {
                    assert!(default_text(text).is_ok(), "[{section}] {key}");
                }
            }
        }
        let ini = parse_ini(&render_default_config("/opt/airflow", "f", "s", "j")).unwrap();
        for (section, options) in &ini {
            for key in options.keys() {
                assert!(read_ini(&ini, section, key).is_ok(), "[{section}] {key}");
            }
        }
        assert_eq!(
            read_ini(&ini, "logging", "simple_log_format"),
            Ok(Some("%(asctime)s %(levelname)s - %(message)s".into()))
        );
    }

    #[test]
    fn multiline_values_match_python_configparser() {
        use super::{parse_ini, raw_value};
        // Cases from Python 3.13 configparser.ConfigParser() (Airflow 3.4.1 default).
        let ini = "[dag_processor]\ndag_bundle_config_list = [\n        {\n            \"name\": \"dags-folder\",\n            \"classpath\": \"airflow.dag_processing.bundles.local.LocalDagBundle\",\n            \"kwargs\": {}\n        }\n    ]\n\n[s_blank]\nkey = line1\n\n    line2\n\n[s_comment]\nkey = line1\n    # this is a comment\n    line2\n\n[s_eq]\nkey = line1\n    foo = bar\n\n[s_indent]\n    key = value\n";
        let v = parse_ini(ini).unwrap();
        assert_eq!(
            raw_value(&v, "dag_processor", "dag_bundle_config_list"),
            Some(
                "[\n{\n\"name\": \"dags-folder\",\n\"classpath\": \"airflow.dag_processing.bundles.local.LocalDagBundle\",\n\"kwargs\": {}\n}\n]"
            )
        );
        assert_eq!(raw_value(&v, "s_blank", "key"), Some("line1\n\nline2"));
        assert_eq!(raw_value(&v, "s_comment", "key"), Some("line1\nline2"));
        assert_eq!(raw_value(&v, "s_eq", "key"), Some("line1\nfoo = bar"));
        assert_eq!(raw_value(&v, "s_indent", "key"), Some("value"));
    }
}
