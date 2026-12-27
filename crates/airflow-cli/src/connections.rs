use std::io::Write;

use serde_json::Value;
use sqlx::Row;

use crate::json::{dumps, parse_qsl, quote, repr, urlencode};
use crate::{
    custom_secrets_backend, exit_message, hidden_entries_warning, print_warning, table,
    write_stdout,
};

const SENSITIVE_PLACEHOLDER: &str = "***";
const CONN_ENV_PREFIX: &str = "AIRFLOW_CONN_";

/// Provider hook connection types shipped with the reference image (`provider.yaml` connection-types).
/// An unknown type stays on the Python fallback so its provider-driven warning list stays exact.
const KNOWN_CONNECTION_TYPES: &str = "adls,athena,aws,azure,azure_ai_agents,azure_analysis_services,azure_batch,azure_compute,azure_container_instance,azure_container_registry,azure_container_volume,azure_cosmos,azure_data_explorer,azure_data_factory,azure_data_lake,azure_fileshare,azure_service_bus,azure_synapse,chime,dataprep,docker,duckdb_aws,elasticsearch,email,emr,fs,ftp,gcp_looker,gcpbigquery,gcpcloudsql,gcpcloudsqldb,gcpspanner,gcpssh,generic,git,google_ads,google_cloud_platform,grpc,http,kubernetes,leveldb,msgraph,mysql,odbc,opensearch,package_index,postgres,powerbi,pydanticai_snowflake,redis,redshift,sftp,slack,slackwebhook,smtp,snowflake,ssh,vault,wasb";

pub async fn dispatch(args: &[String]) -> Option<i32> {
    match args.first().map(String::as_str) {
        Some("get") => get(&args[1..]).await,
        Some("list") => list(&args[1..]).await,
        Some("add") => add(&args[1..]).await,
        Some("delete") => delete(&args[1..]).await,
        Some("export") => export(&args[1..]).await,
        Some("import") => import(&args[1..]).await,
        Some("create-default-connections") => create_default_connections(&args[1..]).await,
        _ => None,
    }
}

fn split_flag(arg: &str) -> (&str, bool) {
    match arg.split_once('=') {
        Some((flag, _)) => (flag, true),
        None => (arg, false),
    }
}

fn take_value(args: &[String], index: &mut usize) -> Option<String> {
    let arg = &args[*index];
    if let Some((_, value)) = arg.split_once('=') {
        *index += 1;
        return Some(value.to_string());
    }
    let value = args.get(*index + 1)?.clone();
    *index += 2;
    Some(value)
}

fn is_flag(arg: &str) -> bool {
    arg != "-" && arg.starts_with('-') && !arg[1..].starts_with(|c: char| c.is_ascii_digit())
}

fn is_verbose(arg: &str) -> bool {
    matches!(split_flag(arg).0, "-v" | "--verbose")
}

fn parse_output_option(args: &[String], index: &mut usize) -> Option<()> {
    if take_value(args, index)? != "table" {
        return None;
    }
    Some(())
}

fn parse_color_option(args: &[String], index: &mut usize) -> Option<()> {
    let value = take_value(args, index)?;
    if !matches!(value.as_str(), "on" | "off" | "auto") {
        return None;
    }
    Some(())
}

fn fernet_keys() -> Option<String> {
    airflow_config::get("core", "fernet_key").filter(|keys| !keys.trim().is_empty())
}

fn known_connection_type(name: &str) -> bool {
    KNOWN_CONNECTION_TYPES.split(',').any(|known| known == name)
}

/// `helpers.validate_key(key, max_length)` with Python's `\w` characters.
fn validate_key(key: &str, max_length: usize) -> Result<(), String> {
    let length = key.chars().count();
    if length > max_length {
        return Err(format!(
            "The key has to be less than {max_length} characters, not {length}"
        ));
    }
    if key.is_empty()
        || !key
            .chars()
            .all(|c| c.is_alphanumeric() || c == '_' || c == '.' || c == '-')
    {
        return Err(format!(
            "The key {} has to be made of alphanumeric characters, dashes, dots and underscores exclusively",
            repr(&Value::String(key.to_string()))
        ));
    }
    if key.contains("..")
        && !airflow_config::get("core", "allow_double_dot_in_ids")
            .and_then(|value| airflow_config::parse_bool(&value))
            .unwrap_or(false)
    {
        return Err(format!(
            "The key {} must not contain consecutive dots ('..') to prevent path traversal",
            repr(&Value::String(key.to_string()))
        ));
    }
    Ok(())
}

#[derive(Clone)]
struct Conn {
    id: Option<i32>,
    conn_id: String,
    conn_type: Option<String>,
    description: Option<String>,
    host: Option<String>,
    schema: Option<String>,
    login: Option<String>,
    password: Option<String>,
    port: Option<i32>,
    is_encrypted: Option<bool>,
    is_extra_encrypted: Option<bool>,
    extra: Option<String>,
    team_name: Option<String>,
}

#[derive(Default)]
struct RawRow {
    id: i32,
    conn_id: String,
    conn_type: String,
    description: Option<String>,
    host: Option<String>,
    schema: Option<String>,
    login: Option<String>,
    password: Option<String>,
    extra: Option<String>,
    port: Option<i32>,
    is_encrypted: bool,
    is_extra_encrypted: bool,
    team_name: Option<String>,
}

fn decrypt_optional(stored: Option<String>, encrypted: bool) -> Result<Option<String>, ()> {
    match (stored, encrypted) {
        (None, _) => Ok(None),
        (Some(value), true) if !value.is_empty() => {
            let keys = fernet_keys().ok_or(())?;
            let raw = airflow_fernet::decrypt(&value, &keys).map_err(|_| ())?;
            String::from_utf8(raw).map(Some).map_err(|_| ())
        }
        (Some(value), _) => Ok(Some(value)),
    }
}

fn raw_from_row(row: &sqlx::postgres::PgRow) -> Result<RawRow, ()> {
    Ok(RawRow {
        id: row.try_get("id").map_err(|_| ())?,
        conn_id: row.try_get("conn_id").map_err(|_| ())?,
        conn_type: row.try_get("conn_type").map_err(|_| ())?,
        description: row.try_get("description").map_err(|_| ())?,
        host: row.try_get("host").map_err(|_| ())?,
        schema: row.try_get("schema").map_err(|_| ())?,
        login: row.try_get("login").map_err(|_| ())?,
        password: row.try_get("password").map_err(|_| ())?,
        extra: row.try_get("extra").map_err(|_| ())?,
        port: row.try_get("port").map_err(|_| ())?,
        is_encrypted: row.try_get("is_encrypted").map_err(|_| ())?,
        is_extra_encrypted: row.try_get("is_extra_encrypted").map_err(|_| ())?,
        team_name: row.try_get("team_name").map_err(|_| ())?,
    })
}

impl RawRow {
    fn decrypt(self) -> Result<Conn, ()> {
        Ok(Conn {
            id: Some(self.id),
            conn_id: self.conn_id,
            conn_type: Some(self.conn_type),
            description: self.description,
            host: self.host,
            schema: self.schema,
            login: self.login,
            password: decrypt_optional(self.password, self.is_encrypted)?,
            port: self.port,
            is_encrypted: Some(self.is_encrypted),
            is_extra_encrypted: Some(self.is_extra_encrypted),
            extra: decrypt_optional(self.extra, self.is_extra_encrypted)?,
            team_name: self.team_name,
        })
    }
}

const CONNECTION_COLUMNS: &str = "id, conn_id, conn_type, description, host, schema, login, password, extra, port, is_encrypted, is_extra_encrypted, team_name";

fn valid_python_scheme(uri: &str) -> String {
    let Some(colon) = uri.find(':') else {
        return String::new();
    };
    let candidate = &uri[..colon];
    let mut chars = candidate.chars();
    let Some(first) = chars.next() else {
        return String::new();
    };
    if !first.is_ascii_alphabetic() {
        return String::new();
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')) {
        return String::new();
    }
    candidate.to_ascii_lowercase()
}

fn unquote(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut raw = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%'
            && index + 2 < bytes.len()
            && let Ok(byte) = u8::from_str_radix(&value[index + 1..index + 3], 16)
        {
            raw.push(byte);
            index += 3;
            continue;
        }
        raw.push(bytes[index]);
        index += 1;
    }
    String::from_utf8_lossy(&raw).into_owned()
}

fn has_python_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(number) => number.as_f64() != Some(0.0),
        Value::String(text) => !text.is_empty(),
        Value::Array(items) => !items.is_empty(),
        Value::Object(map) => !map.is_empty(),
    }
}

fn python_int(value: &Value) -> Option<i64> {
    match value {
        Value::Bool(true) => Some(1),
        Value::Bool(false) => Some(0),
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                return Some(value);
            }
            if let Some(value) = number.as_u64() {
                return i64::try_from(value).ok();
            }
            number.as_f64().map(|value| value.trunc() as i64)
        }
        Value::String(text) => {
            let text = text.trim();
            let (sign, digits) = match text.strip_prefix('-') {
                Some(rest) => (-1_i64, rest),
                None => (1, text.strip_prefix('+').unwrap_or(text)),
            };
            if digits.is_empty() || !digits.chars().all(|c| c.is_ascii_digit()) {
                return None;
            }
            let value: i64 = digits.parse().ok()?;
            value.checked_mul(sign)
        }
        _ => None,
    }
}

fn parse_port(value: &str) -> Option<i32> {
    let trimmed = value.trim();
    let port: u32 = trimmed.parse().ok()?;
    i32::try_from(port).ok()
}

fn validate_extra_json(extra: &str) -> Result<Value, ()> {
    let parsed: Value = serde_json::from_str(extra).map_err(|_| ())?;
    if parsed.is_object() {
        Ok(parsed)
    } else {
        Err(())
    }
}

fn split_url_parts(uri: &str) -> (String, String, String, String, String) {
    // (scheme, authority, path, query, fragment)
    let scheme = valid_python_scheme(uri);
    let without_scheme = if scheme.is_empty() {
        uri
    } else {
        &uri[scheme.len() + 1..]
    };
    let (after_slashes, rest_without_authority) =
        if let Some(rest) = without_scheme.strip_prefix("//") {
            (Some(rest), "")
        } else {
            (None, without_scheme)
        };
    let (authority, rest) = match after_slashes {
        Some(rest) => match rest.find(['/', '?', '#']) {
            Some(index) => (&rest[..index], &rest[index..]),
            None => (rest, ""),
        },
        None => ("", rest_without_authority),
    };
    let (before_fragment, fragment) = match rest.split_once('#') {
        Some((body, frag)) => (body, format!("#{frag}")),
        None => (rest, String::new()),
    };
    let (path, query) = match before_fragment.split_once('?') {
        Some((path, query)) => (path.to_string(), format!("?{query}")),
        None => (before_fragment.to_string(), String::new()),
    };
    (scheme, authority.to_string(), path, query, fragment)
}

fn parse_uri(conn_id: &str, uri: &str) -> Result<Conn, ()> {
    let scheme_count = uri.matches("://").count();
    if scheme_count > 2 {
        return Err(());
    }
    let initial = split_url_parts(uri).0;
    if initial.is_empty() {
        // `Connection._parse_from_uri` still parses the URL, but nothing meaningful is set.
        let empty = Conn {
            id: None,
            conn_id: conn_id.to_string(),
            conn_type: None,
            description: None,
            host: None,
            schema: None,
            login: None,
            password: None,
            port: None,
            is_encrypted: None,
            is_extra_encrypted: None,
            extra: None,
            team_name: None,
        };
        return Ok(empty);
    }
    let host_with_protocol = scheme_count == 2;
    let replacement = if host_with_protocol { "" } else { "//" };
    let rest_of_url = uri.replace(&format!("{initial}://"), replacement);
    if host_with_protocol
        && let Some((protocol_part, _)) = rest_of_url.split_once("://")
        && (protocol_part.contains('@') || protocol_part.contains(':'))
    {
        return Err(());
    }
    let (parsed_scheme, authority, path, query, _fragment) = split_url_parts(&rest_of_url);
    let protocol = if host_with_protocol && !parsed_scheme.is_empty() {
        Some(parsed_scheme)
    } else {
        None
    };
    let (userinfo, host_port) = match authority.rsplit_once('@') {
        Some((userinfo, host_port)) => (Some(userinfo.to_string()), host_port),
        None => (None, authority.as_str()),
    };
    let (login, password) = match userinfo {
        Some(info) => {
            let (user, pass) = match info.split_once(':') {
                Some((user, pass)) => (user.to_string(), Some(pass.to_string())),
                None => (info, None),
            };
            let login = if user.is_empty() {
                user
            } else {
                unquote(&user)
            };
            let password = pass.map(|pass| {
                if pass.is_empty() {
                    pass
                } else {
                    unquote(&pass)
                }
            });
            (Some(login), password)
        }
        None => (None, None),
    };
    let (host_raw, port_text) = if host_port.starts_with('[') {
        match host_port.find(']') {
            Some(end) => {
                let host = &host_port[..=end];
                let rest = &host_port[end + 1..];
                let port = rest.strip_prefix(':');
                (host.to_string(), port.map(str::to_string))
            }
            None => (host_port.to_string(), None),
        }
    } else {
        match host_port.rsplit_once(':') {
            Some((host, port)) if !port.is_empty() && port.chars().all(|c| c.is_ascii_digit()) => {
                (host.to_string(), Some(port.to_string()))
            }
            Some((_host, _))
                if !host_port.ends_with(':') && host_port.matches(':').count() == 1 =>
            {
                return Err(());
            }
            _ => (host_port.to_string(), None),
        }
    };
    let port = match port_text {
        Some(text) => {
            let port: u32 = text.parse().map_err(|_| ())?;
            if port > 65535 {
                return Err(());
            }
            Some(port as i32)
        }
        None => None,
    };
    let hostname = if host_raw.contains('/') {
        let after_at = host_raw.rsplit('@').next().unwrap_or(&host_raw);
        after_at.split(':').next().unwrap_or(after_at).to_string()
    } else {
        host_raw
    };
    let hostname = unquote(&hostname).to_ascii_lowercase();
    let host = if !hostname.is_empty() {
        match &protocol {
            Some(protocol) => Some(format!("{protocol}://{hostname}")),
            None => Some(hostname),
        }
    } else if protocol.is_some() {
        // `_create_host(protocol, "")` returns the empty host.
        Some(String::new())
    } else {
        Some(String::new())
    };
    let quoted_schema = path.get(1..).unwrap_or("");
    let schema = if quoted_schema.is_empty() {
        String::new()
    } else {
        unquote(quoted_schema)
    };
    let conn_type = normalize_conn_type(&initial);
    let (extra, is_extra_encrypted) = if query.is_empty() || query == "?" {
        (None, None)
    } else {
        let query_text = &query[1..];
        let parsed = parse_qsl(query_text);
        let extra = if let Some(Value::String(raw)) = parsed.get("__extra__") {
            raw.clone()
        } else {
            let mut object = serde_json::Map::new();
            for (key, value) in parsed {
                let parsed_value = match &value {
                    Value::String(text) if !text.is_empty() => {
                        serde_json::from_str::<Value>(text).unwrap_or(value.clone())
                    }
                    other => other.clone(),
                };
                object.insert(key, parsed_value);
            }
            dumps(&Value::Object(object), None, false)
        };
        if extra.is_empty() {
            (Some(extra), Some(false))
        } else {
            // Validation mirrors `Connection.set_extra`.
            validate_extra_json(&extra)?;
            let encrypted = fernet_keys().is_some();
            (Some(extra), Some(encrypted))
        }
    };
    let is_encrypted = password
        .as_ref()
        .filter(|value| !value.is_empty())
        .map(|_| fernet_keys().is_some());
    Ok(Conn {
        id: None,
        conn_id: conn_id.to_string(),
        conn_type: Some(conn_type),
        description: None,
        host,
        schema: Some(schema),
        login,
        password,
        port,
        is_encrypted,
        is_extra_encrypted,
        extra,
        team_name: None,
    })
}

fn normalize_conn_type(value: &str) -> String {
    if value == "postgresql" {
        "postgres".to_string()
    } else {
        value.replace('-', "_")
    }
}

/// `Connection.__init__` fields from an explicit mapping (CLI flags or an import object).
struct FieldInput {
    conn_id: String,
    conn_type: Option<String>,
    description: Option<String>,
    host: Option<String>,
    login: Option<String>,
    password: Option<String>,
    schema: Option<String>,
    port: Option<i32>,
    extra: Option<String>,
    uri: Option<String>,
    team_name: Option<String>,
}

fn build_fields(input: FieldInput) -> Result<Conn, ()> {
    if let Some(uri) = input.uri.as_deref().filter(|uri| !uri.is_empty()) {
        let conflicting = input.conn_type.as_deref().is_some_and(|v| !v.is_empty())
            || input.host.as_deref().is_some_and(|v| !v.is_empty())
            || input.login.as_deref().is_some_and(|v| !v.is_empty())
            || input.password.as_deref().is_some_and(|v| !v.is_empty())
            || input.schema.as_deref().is_some_and(|v| !v.is_empty())
            || input.port.is_some_and(|port| port != 0)
            || input.extra.as_deref().is_some_and(|v| !v.is_empty());
        if conflicting {
            return Err(());
        }
        let mut conn = parse_uri(&input.conn_id, uri)?;
        conn.description = input.description;
        conn.team_name = input.team_name;
        return Ok(conn);
    }
    if input.extra.as_deref().is_some_and(|v| !v.is_empty()) {
        validate_extra_json(input.extra.as_deref().unwrap())?;
    }
    let encrypted_extra = input
        .extra
        .as_deref()
        .filter(|value| !value.is_empty())
        .map(|_| fernet_keys().is_some())
        .unwrap_or(false);
    let encrypted_password = input
        .password
        .as_deref()
        .filter(|value| !value.is_empty())
        .map(|_| fernet_keys().is_some());
    Ok(Conn {
        id: None,
        conn_id: input.conn_id,
        conn_type: input.conn_type,
        description: input.description,
        host: input.host,
        schema: input.schema,
        login: input.login,
        password: input.password,
        port: input.port,
        is_encrypted: encrypted_password,
        is_extra_encrypted: Some(encrypted_extra),
        extra: input.extra,
        team_name: input.team_name,
    })
}

/// `Connection.from_json(value, conn_id=...)`.
fn parse_from_json(conn_id: &str, raw: &str) -> Result<Conn, ()> {
    let parsed: Value = serde_json::from_str(raw).map_err(|_| ())?;
    let Value::Object(mut map) = parsed else {
        return Err(());
    };
    let removed_extra = map.remove("extra").unwrap_or(Value::Null);
    let extra = if has_python_truthy(&removed_extra) {
        Some(match removed_extra {
            Value::String(text) => Value::String(text),
            other => Value::String(dumps(&other, None, false)),
        })
    } else {
        None
    };
    let conn_type = map.remove("conn_type");
    let conn_type = match conn_type {
        Some(Value::String(text)) if !text.is_empty() => Some(normalize_conn_type(&text)),
        Some(Value::String(_)) | Some(Value::Null) | None => None,
        Some(_) => return Err(()),
    };
    let port = map.remove("port");
    let port = match port {
        Some(value) if has_python_truthy(&value) => {
            let parsed = python_int(&value).ok_or(())?;
            Some(i32::try_from(parsed).map_err(|_| ())?)
        }
        _ => None,
    };
    let mut input = FieldInput {
        conn_id: conn_id.to_string(),
        conn_type,
        description: None,
        host: None,
        login: None,
        password: None,
        schema: None,
        port,
        extra: extra.and_then(|value| match value {
            Value::String(text) => Some(text),
            _ => None,
        }),
        uri: None,
        team_name: None,
    };
    for (key, value) in map {
        let text = |value: Value| -> Result<Option<String>, ()> {
            match value {
                Value::Null => Ok(None),
                Value::String(text) => Ok(Some(text)),
                _ => Err(()),
            }
        };
        match key.as_str() {
            "description" => input.description = text(value)?,
            "host" => input.host = text(value)?,
            "login" => input.login = text(value)?,
            "password" => input.password = text(value)?,
            "schema" => input.schema = text(value)?,
            "uri" => input.uri = text(value)?,
            "team_name" => input.team_name = text(value)?,
            _ => return Err(()),
        }
    }
    build_fields(input)
}

fn env_extra_encrypted(
    extra: Option<&str>,
    from_json_body: bool,
    has_fernet_key: bool,
) -> Option<bool> {
    match extra {
        Some(extra) => Some(!extra.is_empty() && has_fernet_key),
        None if from_json_body => Some(false),
        None => None,
    }
}

fn parse_env_connection(conn_id: &str, value: &str) -> Result<Conn, ()> {
    parse_env_connection_keyed(conn_id, value, fernet_keys().is_some())
}

fn parse_env_connection_keyed(
    conn_id: &str,
    value: &str,
    has_fernet_key: bool,
) -> Result<Conn, ()> {
    let (parsed, from_json_body) =
        airflow_conn::secret::parse_env_connection_with_origin(conn_id, value).map_err(|_| ())?;
    Ok(Conn {
        id: None,
        is_encrypted: parsed
            .password
            .as_ref()
            .filter(|value| !value.is_empty())
            .map(|_| has_fernet_key),
        is_extra_encrypted: env_extra_encrypted(
            parsed.extra.as_deref(),
            from_json_body,
            has_fernet_key,
        ),
        conn_id: parsed.conn_id,
        conn_type: parsed.conn_type,
        description: parsed.description,
        host: parsed.host,
        schema: parsed.schema,
        login: parsed.login,
        password: parsed.password,
        port: parsed.port,
        extra: parsed.extra,
        team_name: parsed.team_name,
    })
}

fn environment_connection(conn_id: &str) -> Option<Result<Conn, ()>> {
    if airflow_config::multi_team() && conn_id.contains("___") {
        return None;
    }
    let value = std::env::var(format!("{CONN_ENV_PREFIX}{}", conn_id.to_uppercase())).ok()?;
    if value.is_empty() {
        return None;
    }
    Some(parse_env_connection(conn_id, &value))
}

impl Conn {
    fn extra_dejson(&self) -> Result<Value, ()> {
        let Some(extra) = self.extra.as_deref().filter(|text| !text.is_empty()) else {
            return Ok(Value::Object(serde_json::Map::new()));
        };
        validate_extra_json(extra)
    }

    fn get_uri(&self) -> Result<String, ()> {
        let mut uri = match self.conn_type.as_deref().filter(|value| !value.is_empty()) {
            Some(conn_type) => format!("{}://", conn_type.to_lowercase().replace('_', "-")),
            None => "//".to_string(),
        };
        let mut host_to_use = self.host.clone();
        let mut protocol_to_add: Option<String> = None;
        if let Some(host) = &self.host
            && let Some((protocol, rest)) = host.split_once("://")
        {
            if Some(protocol.to_string()) == self.conn_type {
                host_to_use = self.host.clone();
            } else {
                host_to_use = Some(rest.to_string());
                protocol_to_add = Some(protocol.to_string());
            }
        }
        if let Some(protocol) = protocol_to_add {
            uri.push_str(&format!("{protocol}://"));
        }
        let mut authority_block = String::new();
        if let Some(login) = &self.login {
            authority_block.push_str(&quote(login));
        }
        if let Some(password) = &self.password {
            authority_block.push(':');
            authority_block.push_str(&quote(password));
        }
        if !authority_block.is_empty() {
            authority_block.push('@');
            uri.push_str(&authority_block);
        }
        let mut host_block = String::new();
        if let Some(host) = &host_to_use
            && !host.is_empty()
        {
            host_block.push_str(&quote(host));
        }
        if let Some(port) = self.port.filter(|port| *port != 0) {
            if host_block.is_empty() && authority_block.is_empty() {
                host_block.push_str(&format!("@:{port}"));
            } else {
                host_block.push_str(&format!(":{port}"));
            }
        }
        if let Some(schema) = &self.schema
            && !schema.is_empty()
        {
            host_block.push('/');
            host_block.push_str(&quote(schema));
        }
        uri.push_str(&host_block);
        if let Some(extra) = &self.extra
            && !extra.is_empty()
        {
            let extra_dict = self.extra_dejson()?;
            let Value::Object(map) = extra_dict else {
                return Err(());
            };
            let can_flatten = map.values().all(Value::is_string);
            let query = urlencode(&map);
            let roundtrip = parse_qsl(&query);
            let equal = map.len() == roundtrip.len()
                && map
                    .iter()
                    .all(|(key, value)| roundtrip.get(key) == Some(value));
            let query = if can_flatten && !query.is_empty() && equal {
                query
            } else {
                let mut single = serde_json::Map::new();
                single.insert("__extra__".to_string(), Value::String(extra.clone()));
                urlencode(&single)
            };
            uri.push_str(if self.schema.as_deref().is_some_and(|s| !s.is_empty()) {
                "?"
            } else {
                "/?"
            });
            uri.push_str(&query);
        }
        Ok(uri)
    }
}

fn mask_uri_credentials(uri: &str) -> String {
    if uri.is_empty() {
        return uri.to_string();
    }
    let scheme = valid_python_scheme(uri);
    if scheme.is_empty() {
        return SENSITIVE_PLACEHOLDER.to_string();
    }
    let after_scheme = &uri[scheme.len() + 1..];
    let Some(rest) = after_scheme.strip_prefix("//") else {
        return uri.to_string();
    };
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let tail = &rest[authority_end..];
    match authority.split_once('@') {
        Some((_credentials, host_port)) => {
            format!("{scheme}://{SENSITIVE_PLACEHOLDER}:{SENSITIVE_PLACEHOLDER}@{host_port}{tail}")
        }
        None => uri.to_string(),
    }
}

fn bool_text(value: bool) -> String {
    if value { "True" } else { "False" }.to_string()
}

fn display_option(conn: &Conn) -> Result<String, ()> {
    let value = conn.extra_dejson()?;
    Ok(if value.as_object().is_some_and(|map| !map.is_empty()) {
        repr(&value)
    } else {
        "{}".to_string()
    })
}

fn extra_redacted(conn: &Conn) -> Result<String, ()> {
    let value = conn.extra_dejson()?;
    let redacted = airflow_conn::redact_value(&value, "");
    Ok(repr(&redacted))
}

fn full_details_row(conn: &Conn) -> Result<Vec<String>, ()> {
    let uri = conn.get_uri()?;
    Ok(vec![
        conn.id
            .map(|id| id.to_string())
            .unwrap_or_else(|| "None".to_string()),
        conn.conn_id.clone(),
        conn.conn_type.clone().unwrap_or_else(|| "None".to_string()),
        conn.description
            .clone()
            .unwrap_or_else(|| "None".to_string()),
        conn.host.clone().unwrap_or_else(|| "None".to_string()),
        conn.schema.clone().unwrap_or_else(|| "None".to_string()),
        conn.login.clone().unwrap_or_else(|| "None".to_string()),
        conn.password.clone().unwrap_or_else(|| "None".to_string()),
        conn.port
            .map(|port| port.to_string())
            .unwrap_or_else(|| "None".to_string()),
        conn.is_encrypted
            .map(bool_text)
            .unwrap_or_else(|| "None".to_string()),
        conn.is_extra_encrypted
            .map(bool_text)
            .unwrap_or_else(|| "None".to_string()),
        display_option(conn)?,
        uri,
    ])
}

fn masked_details_row(conn: &Conn) -> Result<Vec<String>, ()> {
    let uri = conn.get_uri()?;
    let extra = conn.extra_dejson()?;
    let extra_cell = if extra.as_object().is_some_and(|map| !map.is_empty()) {
        SENSITIVE_PLACEHOLDER.to_string()
    } else {
        "{}".to_string()
    };
    Ok(vec![
        conn.id
            .map(|id| id.to_string())
            .unwrap_or_else(|| "None".to_string()),
        conn.conn_id.clone(),
        conn.conn_type.clone().unwrap_or_else(|| "None".to_string()),
        conn.description
            .clone()
            .unwrap_or_else(|| "None".to_string()),
        conn.host.clone().unwrap_or_else(|| "None".to_string()),
        conn.schema.clone().unwrap_or_else(|| "None".to_string()),
        conn.login.clone().unwrap_or_else(|| "None".to_string()),
        match &conn.password {
            Some(password) if !password.is_empty() => SENSITIVE_PLACEHOLDER.to_string(),
            Some(password) => password.clone(),
            None => "None".to_string(),
        },
        conn.port
            .map(|port| port.to_string())
            .unwrap_or_else(|| "None".to_string()),
        conn.is_encrypted
            .map(bool_text)
            .unwrap_or_else(|| "None".to_string()),
        conn.is_extra_encrypted
            .map(bool_text)
            .unwrap_or_else(|| "None".to_string()),
        extra_cell,
        mask_uri_credentials(&uri),
    ])
}

async fn get(args: &[String]) -> Option<i32> {
    let mut conn_id: Option<String> = None;
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if is_flag(arg) {
            match split_flag(arg).0 {
                "-o" | "--output" => parse_output_option(args, &mut index)?,
                "--color" => parse_color_option(args, &mut index)?,
                flag if is_verbose(flag) => return None,
                _ => return None,
            }
        } else {
            if conn_id.is_some() {
                return None;
            }
            conn_id = Some(arg.clone());
            index += 1;
        }
    }
    let conn_id = conn_id?;
    if custom_secrets_backend() {
        return None;
    }
    let conn = if let Some(result) = environment_connection(&conn_id) {
        result.ok()?
    } else {
        let pool = airflow_db::pool().await?;
        let row = sqlx::query(sqlx::AssertSqlSafe(format!(
            "select {CONNECTION_COLUMNS} from connection where conn_id = $1 and team_name is null limit 1"
        )))
        .bind(&conn_id)
        .fetch_optional(pool)
        .await
        .ok()?;
        match row {
            Some(row) => raw_from_row(&row).ok()?.decrypt().ok()?,
            None => return exit_message("Connection not found."),
        }
    };
    let row = full_details_row(&conn).ok()?;
    write_stdout(&table(
        &[
            "id",
            "conn_id",
            "conn_type",
            "description",
            "host",
            "schema",
            "login",
            "password",
            "port",
            "is_encrypted",
            "is_extra_encrypted",
            "extra_dejson",
            "get_uri",
        ],
        &[row],
    ));
    Some(0)
}

async fn list(args: &[String]) -> Option<i32> {
    let mut show_values = false;
    let mut hide_sensitive = false;
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        match split_flag(arg).0 {
            "--show-values" => {
                if arg.contains('=') {
                    return None;
                }
                show_values = true;
                index += 1;
            }
            "--hide-sensitive" => {
                if arg.contains('=') {
                    return None;
                }
                hide_sensitive = true;
                index += 1;
            }
            "-o" | "--output" => parse_output_option(args, &mut index)?,
            flag if is_verbose(flag) => return None,
            _ => return None,
        }
    }
    if hide_sensitive && !show_values {
        return exit_message("--hide-sensitive can only be used with --show-values");
    }
    if custom_secrets_backend() {
        return None;
    }
    if let Some(warning) = hidden_entries_warning("connections", CONN_ENV_PREFIX) {
        print_warning(&warning);
    }
    let pool = airflow_db::pool().await?;
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "select {CONNECTION_COLUMNS} from connection order by id"
    )))
    .fetch_all(pool)
    .await
    .ok()?;
    if !show_values {
        let mut output = Vec::with_capacity(rows.len());
        for row in rows {
            let raw = raw_from_row(&row).ok()?;
            output.push(vec![raw.conn_id, raw.conn_type]);
        }
        write_stdout(&table(&["conn_id", "conn_type"], &output));
        return Some(0);
    }
    let headers = [
        "id",
        "conn_id",
        "conn_type",
        "description",
        "host",
        "schema",
        "login",
        "password",
        "port",
        "is_encrypted",
        "is_extra_encrypted",
        "extra_dejson",
        "get_uri",
    ];
    let mut output = Vec::with_capacity(rows.len());
    for row in rows {
        let conn = raw_from_row(&row).ok()?.decrypt().ok()?;
        let line = if hide_sensitive {
            masked_details_row(&conn).ok()?
        } else {
            full_details_row(&conn).ok()?
        };
        output.push(line);
    }
    write_stdout(&table(&headers, &output));
    Some(0)
}

fn encrypt_password(password: Option<&str>) -> Result<(Option<String>, bool), ()> {
    match password.filter(|value| !value.is_empty()) {
        Some(value) => match fernet_keys() {
            Some(keys) => {
                let token = airflow_fernet::encrypt_new(value.as_bytes(), &keys).map_err(|_| ())?;
                Ok((Some(token), true))
            }
            None => Ok((Some(value.to_string()), false)),
        },
        None => Ok((None, false)),
    }
}

fn encrypt_extra(extra: Option<&str>) -> Result<(Option<String>, bool), ()> {
    match extra {
        None => Ok((None, false)),
        Some("") => Ok((Some(String::new()), false)),
        Some(value) => match fernet_keys() {
            Some(keys) => {
                let token = airflow_fernet::encrypt_new(value.as_bytes(), &keys).map_err(|_| ())?;
                Ok((Some(token), true))
            }
            None => Ok((Some(value.to_string()), false)),
        },
    }
}

struct StoredConnection {
    conn: Conn,
    stored_password: Option<String>,
    is_encrypted: bool,
    stored_extra: Option<String>,
    is_extra_encrypted: bool,
}

fn prepare_storage(conn: Conn) -> Result<StoredConnection, ()> {
    let (stored_password, is_encrypted) = encrypt_password(conn.password.as_deref())?;
    let (stored_extra, is_extra_encrypted) = encrypt_extra(conn.extra.as_deref())?;
    Ok(StoredConnection {
        conn,
        stored_password,
        is_encrypted,
        stored_extra,
        is_extra_encrypted,
    })
}

async fn insert_stored(storage: &StoredConnection) -> Result<(), String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let conn = &storage.conn;
    sqlx::query(
        r#"
        insert into connection
            (conn_id, conn_type, description, host, login, schema, port,
             password, is_encrypted, extra, is_extra_encrypted, team_name)
        values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
        "#,
    )
    .bind(&conn.conn_id)
    .bind(conn.conn_type.clone().unwrap_or_default())
    .bind(&conn.description)
    .bind(&conn.host)
    .bind(&conn.login)
    .bind(&conn.schema)
    .bind(conn.port)
    .bind(&storage.stored_password)
    .bind(storage.is_encrypted)
    .bind(&storage.stored_extra)
    .bind(storage.is_extra_encrypted)
    .bind(&conn.team_name)
    .execute(pool)
    .await
    .map_err(|err| err.to_string())?;
    Ok(())
}

async fn update_stored(storage: &StoredConnection) -> Result<(), String> {
    let pool = airflow_db::pool()
        .await
        .ok_or_else(|| "database unavailable".to_string())?;
    let conn = &storage.conn;
    sqlx::query(
        r#"
        update connection
           set conn_type = $2, description = $3, host = $4, login = $5, schema = $6,
               port = $7, password = $8, is_encrypted = $9, extra = $10,
               is_extra_encrypted = $11, team_name = $12
         where conn_id = $1
        "#,
    )
    .bind(&conn.conn_id)
    .bind(conn.conn_type.clone().unwrap_or_default())
    .bind(&conn.description)
    .bind(&conn.host)
    .bind(&conn.login)
    .bind(&conn.schema)
    .bind(conn.port)
    .bind(&storage.stored_password)
    .bind(storage.is_encrypted)
    .bind(&storage.stored_extra)
    .bind(storage.is_extra_encrypted)
    .bind(&conn.team_name)
    .execute(pool)
    .await
    .map_err(|err| err.to_string())?;
    Ok(())
}

async fn add(args: &[String]) -> Option<i32> {
    let mut positionals: Vec<String> = Vec::new();
    let mut conn_uri: Option<String> = None;
    let mut conn_json: Option<String> = None;
    let mut conn_type: Option<String> = None;
    let mut conn_description: Option<String> = None;
    let mut conn_host: Option<String> = None;
    let mut conn_login: Option<String> = None;
    let mut conn_password: Option<String> = None;
    let mut conn_schema: Option<String> = None;
    let mut conn_port: Option<String> = None;
    let mut conn_extra: Option<String> = None;
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if is_flag(arg) {
            match split_flag(arg).0 {
                "--conn-uri" => conn_uri = Some(take_value(args, &mut index)?),
                "--conn-json" => conn_json = Some(take_value(args, &mut index)?),
                "--conn-type" => conn_type = Some(take_value(args, &mut index)?),
                "--conn-description" => conn_description = Some(take_value(args, &mut index)?),
                "--conn-host" => conn_host = Some(take_value(args, &mut index)?),
                "--conn-login" => conn_login = Some(take_value(args, &mut index)?),
                "--conn-password" => conn_password = Some(take_value(args, &mut index)?),
                "--conn-schema" => conn_schema = Some(take_value(args, &mut index)?),
                "--conn-port" => conn_port = Some(take_value(args, &mut index)?),
                "--conn-extra" => conn_extra = Some(take_value(args, &mut index)?),
                flag if is_verbose(flag) => return None,
                _ => return None,
            }
        } else {
            positionals.push(arg.clone());
            index += 1;
        }
    }
    let [conn_id] = positionals.as_slice() else {
        return None;
    };
    if let Err(message) = validate_key(conn_id, 200) {
        return exit_message(&format!("Could not create connection. {message}"));
    }
    let truthy = |value: &Option<String>| value.as_deref().is_some_and(|text| !text.is_empty());
    let has_uri = truthy(&conn_uri);
    let has_json = truthy(&conn_json);
    let has_type = truthy(&conn_type);
    if !has_type && !(has_json || has_uri) {
        return exit_message("Must supply either conn-uri or conn-json if not supplying conn-type");
    }
    if has_json && has_uri {
        return exit_message("Cannot supply both conn-uri and conn-json");
    }
    if has_type {
        let value = conn_type.as_deref().unwrap_or_default();
        if !known_connection_type(value) {
            return None;
        }
    }
    if has_uri || has_json {
        let mut invalid: Vec<Value> = Vec::new();
        if has_uri && valid_python_scheme(conn_uri.as_deref().unwrap_or_default()).is_empty() {
            return exit_message(&format!(
                "The URI provided to --conn-uri is invalid: {}",
                conn_uri.as_deref().unwrap_or_default()
            ));
        }
        for (name, value) in [
            ("conn_type", &conn_type),
            ("conn_host", &conn_host),
            ("conn_login", &conn_login),
            ("conn_password", &conn_password),
            ("conn_schema", &conn_schema),
            ("conn_port", &conn_port),
        ] {
            if value.is_some() {
                invalid.push(Value::String(name.to_string()));
            }
        }
        if has_json && conn_extra.as_deref().is_some_and(|text| !text.is_empty()) {
            invalid.push(Value::String("--conn-extra".to_string()));
        }
        if !invalid.is_empty() {
            return exit_message(&format!(
                "The following args are not compatible with the --conn-{} flag: {}",
                if has_uri { "uri" } else { "json" },
                repr(&Value::Array(invalid))
            ));
        }
    }
    let port = match conn_port.as_deref() {
        Some(value) => Some(parse_port(value)?),
        None => None,
    };
    let mut conn = if conn_uri.as_deref().is_some_and(|text| !text.is_empty()) {
        let mut input = parse_uri(conn_id, conn_uri.as_deref().unwrap()).ok()?;
        input.description = conn_description.clone();
        if let Some(extra) = &conn_extra {
            apply_extra(&mut input, extra).ok()?;
        }
        input
    } else if conn_json.as_deref().is_some_and(|text| !text.is_empty()) {
        let conn = parse_from_json(conn_id, conn_json.as_deref().unwrap()).ok()?;
        if conn.conn_type.as_deref().is_none_or(str::is_empty) {
            return exit_message("conn-json is invalid; must supply conn-type");
        }
        conn
    } else {
        let input = FieldInput {
            conn_id: conn_id.clone(),
            conn_type: conn_type.clone(),
            description: conn_description.clone(),
            host: conn_host.clone(),
            login: conn_login.clone(),
            password: conn_password.clone(),
            schema: conn_schema.clone(),
            port,
            extra: conn_extra.clone(),
            uri: None,
            team_name: None,
        };
        build_fields(input).ok()?
    };
    // `Connection.__init__` stores the sanitized id; validate_key's alphabet is a subset.
    conn.conn_id = conn_id.clone();
    let storage = prepare_storage(conn).ok()?;
    match airflow_conn::connection_exists(conn_id).await {
        Ok(true) => {
            return exit_message(&format!(
                "A connection with `conn_id`={conn_id} already exists."
            ));
        }
        Ok(false) => {}
        Err(_) => return None,
    }
    if insert_stored(&storage).await.is_err() {
        return None;
    }
    println!("Successfully added `conn_id`={conn_id}");
    let row = vec![
        storage.conn.conn_id.clone(),
        storage
            .conn
            .conn_type
            .clone()
            .unwrap_or_else(|| "None".to_string()),
        storage
            .conn
            .host
            .clone()
            .unwrap_or_else(|| "None".to_string()),
        storage
            .conn
            .login
            .clone()
            .unwrap_or_else(|| "None".to_string()),
        storage
            .conn
            .port
            .map(|port| port.to_string())
            .unwrap_or_else(|| "None".to_string()),
        extra_redacted(&storage.conn).ok()?,
    ];
    write_stdout(&table(
        &["conn_id", "conn_type", "host", "login", "port", "extra"],
        &[row],
    ));
    Some(0)
}

fn apply_extra(conn: &mut Conn, extra: &str) -> Result<(), ()> {
    if extra.is_empty() {
        conn.extra = Some(String::new());
        conn.is_extra_encrypted = Some(false);
        return Ok(());
    }
    validate_extra_json(extra)?;
    conn.extra = Some(extra.to_string());
    conn.is_extra_encrypted = Some(fernet_keys().is_some());
    Ok(())
}

async fn delete(args: &[String]) -> Option<i32> {
    let mut positionals: Vec<String> = Vec::new();
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if is_flag(arg) {
            match split_flag(arg).0 {
                "--color" => parse_color_option(args, &mut index)?,
                flag if is_verbose(flag) => return None,
                _ => return None,
            }
        } else {
            positionals.push(arg.clone());
            index += 1;
        }
    }
    let [conn_id] = positionals.as_slice() else {
        return None;
    };
    match airflow_conn::delete_connection_row(conn_id).await {
        Ok(true) => {
            println!("Successfully deleted connection with `conn_id`={conn_id}");
            Some(0)
        }
        Ok(false) => exit_message(&format!(
            "Did not find a connection with `conn_id`={conn_id}"
        )),
        Err(_) => None,
    }
}

fn connection_to_dict(conn: &Conn) -> Value {
    let mut map = serde_json::Map::new();
    map.insert(
        "conn_type".to_string(),
        match &conn.conn_type {
            Some(text) => Value::String(text.clone()),
            None => Value::Null,
        },
    );
    map.insert(
        "description".to_string(),
        match &conn.description {
            Some(text) => Value::String(text.clone()),
            None => Value::Null,
        },
    );
    map.insert(
        "login".to_string(),
        match &conn.login {
            Some(text) => Value::String(text.clone()),
            None => Value::Null,
        },
    );
    map.insert(
        "password".to_string(),
        match &conn.password {
            Some(text) => Value::String(text.clone()),
            None => Value::Null,
        },
    );
    map.insert(
        "host".to_string(),
        match &conn.host {
            Some(text) => Value::String(text.clone()),
            None => Value::Null,
        },
    );
    map.insert(
        "port".to_string(),
        match conn.port {
            Some(port) => Value::from(port),
            None => Value::Null,
        },
    );
    map.insert(
        "schema".to_string(),
        match &conn.schema {
            Some(text) => Value::String(text.clone()),
            None => Value::Null,
        },
    );
    map.insert(
        "extra".to_string(),
        match &conn.extra {
            Some(text) => Value::String(text.clone()),
            None => Value::Null,
        },
    );
    Value::Object(map)
}

async fn export(args: &[String]) -> Option<i32> {
    let mut positionals: Vec<String> = Vec::new();
    let mut format: Option<String> = None;
    let mut file_format: Option<String> = None;
    let mut serialization_format: Option<String> = None;
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if is_flag(arg) {
            match split_flag(arg).0 {
                "--format" => {
                    let value = take_value(args, &mut index)?;
                    if !matches!(value.as_str(), "json" | "yaml" | "env") {
                        return None;
                    }
                    format = Some(value);
                }
                "--file-format" => {
                    let value = take_value(args, &mut index)?;
                    if !matches!(value.as_str(), "json" | "yaml" | "env") {
                        return None;
                    }
                    file_format = Some(value);
                }
                "--serialization-format" => {
                    let value = take_value(args, &mut index)?.trim().to_lowercase();
                    if value.is_empty() {
                        return None;
                    } else if matches!(value.as_str(), "json" | "uri") {
                        serialization_format = Some(value);
                    } else {
                        return None;
                    }
                }
                flag if is_verbose(flag) => return None,
                _ => return None,
            }
        } else {
            positionals.push(arg.clone());
            index += 1;
        }
    }
    let [path] = positionals.as_slice() else {
        return None;
    };
    let stdout = path == "-";
    let mut file = None;
    if !stdout {
        file = Some(match std::fs::File::create(path) {
            Ok(file) => file,
            Err(_) => return None,
        });
    }
    if format.is_some() && file_format.is_some() {
        return exit_message("Option `--format` is deprecated.  Use `--file-format` instead.");
    }
    let provided = format
        .as_deref()
        .or(file_format.as_deref())
        .map(|value| format!(".{value}"));
    let filetype = if stdout {
        provided.unwrap_or_else(|| ".json".to_string())
    } else if let Some(provided) = provided {
        provided
    } else {
        std::path::Path::new(path)
            .extension()
            .and_then(|ext| ext.to_str())
            .map(|ext| format!(".{}", ext.to_lowercase()))
            .unwrap_or_default()
    };
    if !matches!(filetype.as_str(), ".yaml" | ".json" | ".env") {
        return exit_message(
            "Unsupported file format. The file must have the extension .yaml, .json, .env.",
        );
    }
    if serialization_format.is_some() && filetype != ".env" {
        return exit_message(
            "Option `--serialization-format` may only be used with file type `env`.",
        );
    }
    if filetype == ".yaml" {
        return None;
    }
    let pool = airflow_db::pool().await?;
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "select {CONNECTION_COLUMNS} from connection order by conn_id"
    )))
    .fetch_all(pool)
    .await
    .ok()?;
    let mut connections = Vec::with_capacity(rows.len());
    for row in rows {
        let conn = raw_from_row(&row).ok()?.decrypt().ok()?;
        // `Connection.extra` validates the JSON dict on access.
        conn.extra_dejson().ok()?;
        connections.push(conn);
    }
    let serialization = serialization_format.as_deref().unwrap_or("uri");
    let body = match filetype.as_str() {
        ".json" => {
            let mut map = serde_json::Map::new();
            for conn in &connections {
                map.insert(conn.conn_id.clone(), connection_to_dict(conn));
            }
            dumps(&Value::Object(map), Some(2), false)
        }
        ".env" => {
            let mut body = String::new();
            for conn in &connections {
                let serialized = if serialization == "json" {
                    dumps(&connection_to_dict(conn), None, false)
                } else {
                    conn.get_uri().ok()?
                };
                body.push_str(&format!("{}={}\n", conn.conn_id, serialized));
            }
            body
        }
        _ => return None,
    };
    let count = connections.len();
    if stdout {
        write_stdout(&body);
        let _ = write!(
            std::io::stderr(),
            "\n{count} Connections successfully exported.\n"
        );
    } else {
        file.as_mut().unwrap().write_all(body.as_bytes()).ok()?;
        println!("{count} Connections successfully exported to {path}.");
    }
    Some(0)
}

fn parse_import_dict(key: &str, value: &Value) -> Result<Conn, ()> {
    match value {
        Value::String(text) => parse_uri(key, text),
        Value::Object(map) => {
            let allowed = [
                "conn_id",
                "conn_type",
                "description",
                "host",
                "login",
                "password",
                "schema",
                "port",
                "extra",
                "uri",
                "team_name",
                "extra_dejson",
            ];
            if !map.keys().all(|key| allowed.contains(&key.as_str())) {
                return Err(());
            }
            if map.contains_key("extra") && map.contains_key("extra_dejson") {
                return Err(());
            }
            if let Some(conn_id) = map.get("conn_id")
                && conn_id.as_str() != Some(key)
            {
                return Err(());
            }
            let mut object = map.clone();
            if let Some(extra_dejson) = object.remove("extra_dejson") {
                object.insert(
                    "extra".to_string(),
                    Value::String(dumps(&extra_dejson, None, false)),
                );
            }
            let mut input = FieldInput {
                conn_id: key.to_string(),
                conn_type: None,
                description: None,
                host: None,
                login: None,
                password: None,
                schema: None,
                port: None,
                extra: None,
                uri: None,
                team_name: None,
            };
            let text = |value: Value| -> Result<Option<String>, ()> {
                match value {
                    Value::Null => Ok(None),
                    Value::String(text) => Ok(Some(text)),
                    _ => Err(()),
                }
            };
            for (name, value) in object {
                match name.as_str() {
                    "conn_id" => {}
                    "conn_type" => input.conn_type = text(value)?,
                    "description" => input.description = text(value)?,
                    "host" => input.host = text(value)?,
                    "login" => input.login = text(value)?,
                    "password" => input.password = text(value)?,
                    "schema" => input.schema = text(value)?,
                    "uri" => input.uri = text(value)?,
                    "team_name" => input.team_name = text(value)?,
                    "port" => match value {
                        Value::Null => input.port = None,
                        Value::String(ref text) if text.is_empty() => input.port = None,
                        ref value => {
                            let port = python_int(value).ok_or(())?;
                            input.port = Some(i32::try_from(port).map_err(|_| ())?);
                        }
                    },
                    "extra" => match value {
                        Value::Null => input.extra = None,
                        Value::String(text) => input.extra = Some(text),
                        value if has_python_truthy(&value) => {
                            input.extra = Some(dumps(&value, None, false));
                        }
                        _ => return Err(()),
                    },
                    _ => return Err(()),
                }
            }
            build_fields(input)
        }
        _ => Err(()),
    }
}

async fn import(args: &[String]) -> Option<i32> {
    let mut positionals: Vec<String> = Vec::new();
    let mut overwrite = false;
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if is_flag(arg) {
            match split_flag(arg).0 {
                "--overwrite" => {
                    if arg.contains('=') {
                        return None;
                    }
                    overwrite = true;
                    index += 1;
                }
                flag if is_verbose(flag) => return None,
                _ => return None,
            }
        } else {
            positionals.push(arg.clone());
            index += 1;
        }
    }
    let [path] = positionals.as_slice() else {
        return None;
    };
    if !std::path::Path::new(path).exists() {
        return exit_message("Missing connections file.");
    }
    let extension = std::path::Path::new(path)
        .extension()
        .and_then(|ext| ext.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    let raw_entries: Vec<(String, Value)> = match extension.as_str() {
        "json" => {
            let text = std::fs::read_to_string(path).ok()?;
            let parsed: Value = serde_json::from_str(&text).ok()?;
            let Value::Object(map) = parsed else {
                return None;
            };
            map.into_iter().collect()
        }
        "env" => {
            let text = std::fs::read_to_string(path).ok()?;
            let mut entries: Vec<(String, Vec<String>)> = Vec::new();
            for line in text.lines() {
                if line.is_empty() || line.trim_start().starts_with('#') {
                    continue;
                }
                let (key, value) = line.split_once('=')?;
                if key.is_empty() || value.is_empty() {
                    return None;
                }
                if let Some((_, values)) = entries.iter_mut().find(|(name, _)| name == key) {
                    values.push(value.to_string());
                } else {
                    entries.push((key.to_string(), vec![value.to_string()]));
                }
            }
            let mut result = Vec::new();
            for (key, mut values) in entries {
                if values.len() > 1 {
                    return None;
                }
                result.push((key, Value::String(values.remove(0))));
            }
            result
        }
        _ => return None,
    };
    let mut pending: Vec<StoredConnection> = Vec::new();
    for (key, value) in raw_entries {
        if let Value::Array(items) = value {
            if items.len() > 1 {
                return None;
            }
            for item in items {
                pending.push(prepare_storage(parse_import_dict(&key, &item).ok()?).ok()?);
            }
        } else {
            pending.push(prepare_storage(parse_import_dict(&key, &value).ok()?).ok()?);
        }
    }
    let pool = airflow_db::pool().await?;
    for storage in pending {
        let key = storage.conn.conn_id.clone();
        if let Err(message) = validate_key(&key, 200) {
            println!("Could not import connection. {message}");
            continue;
        }
        let existing_id: Option<i32> =
            sqlx::query_scalar("select id from connection where conn_id = $1 limit 1")
                .bind(&key)
                .fetch_optional(pool)
                .await
                .ok()?;
        match existing_id {
            Some(_) if !overwrite => {
                println!("Could not import connection {key}: connection already exists.");
                continue;
            }
            Some(_) => {
                if update_stored(&storage).await.is_err() {
                    return None;
                }
            }
            None => {
                if insert_stored(&storage).await.is_err() {
                    return None;
                }
            }
        }
        println!("Imported connection {key}");
    }
    Some(0)
}

/// `airflow connections create-default-connections`: the 3.4.1 `get_default_connections()` rows
/// (`airflow/utils/db.py:209-640`), inserted only when the `conn_id` is not already present
/// (`merge_conn`).
async fn create_default_connections(args: &[String]) -> Option<i32> {
    let mut index = 0;
    while index < args.len() {
        let arg = &args[index];
        if !is_flag(arg) {
            return None;
        }
        match split_flag(arg).0 {
            "-v" | "--verbose" => {
                if arg.contains('=') {
                    return None;
                }
                index += 1;
            }
            _ => return None,
        }
    }
    let defaults: Vec<DefaultConnectionRow> =
        serde_json::from_str(DEFAULT_CONNECTIONS_JSON).ok()?;
    let pool = airflow_db::pool().await?;
    for row in defaults {
        let exists: bool =
            sqlx::query_scalar("select exists(select 1 from connection where conn_id = $1)")
                .bind(&row.conn_id)
                .fetch_one(pool)
                .await
                .ok()?;
        if exists {
            continue;
        }
        let host = if row.conn_id == "sqlite_default" {
            Some(format!("{}/sqlite_default.db", temp_dir()))
        } else {
            row.host
        };
        let conn = Conn {
            id: None,
            conn_id: row.conn_id,
            conn_type: Some(row.conn_type),
            description: row.description,
            host,
            schema: row.schema,
            login: row.login,
            password: row.password,
            port: row.port,
            is_encrypted: None,
            is_extra_encrypted: None,
            extra: row.extra,
            team_name: None,
        };
        let storage = prepare_storage(conn).ok()?;
        if insert_stored(&storage).await.is_err() {
            return None;
        }
    }
    Some(0)
}

#[derive(serde::Deserialize)]
struct DefaultConnectionRow {
    conn_id: String,
    conn_type: String,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    host: Option<String>,
    #[serde(default)]
    login: Option<String>,
    #[serde(default)]
    password: Option<String>,
    #[serde(default)]
    schema: Option<String>,
    #[serde(default)]
    port: Option<i32>,
    #[serde(default)]
    extra: Option<String>,
}

const DEFAULT_CONNECTIONS_JSON: &str = include_str!("../assets/default_connections.json");

/// `tempfile.gettempdir()` for the default SQLite connection host.
fn temp_dir() -> String {
    for name in ["TMPDIR", "TEMP", "TMP"] {
        if let Some(value) = std::env::var_os(name) {
            let text = value.to_string_lossy();
            let trimmed = text.trim_end_matches('/');
            let candidate = if trimmed.is_empty() { "/" } else { trimmed };
            if std::path::Path::new(candidate).is_dir() {
                return candidate.to_string();
            }
        }
    }
    "/tmp".to_string()
}

#[cfg(test)]
mod tests {
    #[test]
    fn percent_before_a_multibyte_character_stays_literal() {
        assert_eq!(super::unquote("%aé"), "%aé");
        assert_eq!(super::unquote("%é1"), "%é1");
        assert_eq!(super::unquote("%+f"), "%+f");
        assert_eq!(super::unquote("%C3%A9%4"), "é%4");
    }

    use super::*;

    #[test]
    fn uri_parsing_and_get_uri_match_airflow() {
        let conn = parse_uri("x", "http://u:p@host:8080/db?x=1&y=hello%20world").unwrap();
        assert_eq!(conn.conn_type.as_deref(), Some("http"));
        assert_eq!(conn.host.as_deref(), Some("host"));
        assert_eq!(conn.schema.as_deref(), Some("db"));
        assert_eq!(conn.login.as_deref(), Some("u"));
        assert_eq!(conn.password.as_deref(), Some("p"));
        assert_eq!(conn.port, Some(8080));
        assert_eq!(
            conn.extra.as_deref(),
            Some(r#"{"x": 1, "y": "hello world"}"#)
        );
        assert_eq!(
            conn.get_uri().unwrap(),
            "http://u:p@host:8080/db?__extra__=%7B%22x%22%3A+1%2C+%22y%22%3A+%22hello+world%22%7D"
        );

        let conn = parse_uri("x", "postgresql://user:pa%2Fss@Host.COM:5432/my%20db?a=1").unwrap();
        assert_eq!(conn.conn_type.as_deref(), Some("postgres"));
        assert_eq!(conn.host.as_deref(), Some("host.com"));
        assert_eq!(conn.schema.as_deref(), Some("my db"));
        assert_eq!(conn.password.as_deref(), Some("pa/ss"));
        assert_eq!(
            conn.get_uri().unwrap(),
            "postgres://user:pa%2Fss@host.com:5432/my%20db?__extra__=%7B%22a%22%3A+1%7D"
        );

        let conn = parse_uri("x", "gcp://https://example.com:8443/path").unwrap();
        assert_eq!(conn.host.as_deref(), Some("https://example.com"));
        assert_eq!(conn.port, Some(8443));
        assert_eq!(
            conn.get_uri().unwrap(),
            "gcp://https://example.com:8443/path"
        );

        let conn = parse_uri("x", "foo:bar").unwrap();
        assert_eq!(conn.conn_type.as_deref(), Some("foo"));
        assert_eq!(conn.host.as_deref(), Some(""));
        assert_eq!(conn.schema.as_deref(), Some("ar"));
        assert_eq!(conn.get_uri().unwrap(), "foo:///ar");
    }

    #[test]
    fn string_extras_flatten_and_credentials_mask() {
        let conn = parse_uri("x", "http://h?a=b&c=d").unwrap();
        assert_eq!(conn.extra.as_deref(), Some(r#"{"a": "b", "c": "d"}"#));
        assert_eq!(conn.get_uri().unwrap(), "http://h/?a=b&c=d");
        assert_eq!(
            mask_uri_credentials("postgresql://user:pass@host:5432/db?x=1"),
            "postgresql://***:***@host:5432/db?x=1"
        );
        assert_eq!(mask_uri_credentials("mysql://host/db"), "mysql://host/db");
        assert_eq!(mask_uri_credentials("not a uri"), "***");
    }

    #[test]
    fn json_connection_parsing_matches_airflow() {
        let conn =
            parse_from_json("x", r#"{"conn_type":"postgresql","extra":{"b":1,"a":"x"}}"#).unwrap();
        assert_eq!(conn.conn_type.as_deref(), Some("postgres"));
        assert_eq!(conn.extra.as_deref(), Some(r#"{"b": 1, "a": "x"}"#));
        assert_eq!(
            conn.get_uri().unwrap(),
            "postgres:///?__extra__=%7B%22b%22%3A+1%2C+%22a%22%3A+%22x%22%7D"
        );
        let conn =
            parse_from_json("x", r#"{"conn_type":"http","host":"h","port":"8080"}"#).unwrap();
        assert_eq!(conn.port, Some(8080));
        assert_eq!(conn.get_uri().unwrap(), "http://h:8080");
    }

    #[test]
    fn env_connection_extra_encryption_flags_match_airflow_341() {
        // Airflow 3.4.1: JSON path always assigns extra (even None) so set_extra marks
        // is_extra_encrypted False; URI path leaves it unset when there is no query.
        let json_no_extra = parse_env_connection(
            "c",
            r#"{"conn_type":"http","host":"h","login":"u","password":"p"}"#,
        )
        .unwrap();
        assert_eq!(json_no_extra.is_extra_encrypted, Some(false));

        let json_empty_extra = parse_env_connection(
            "c",
            r#"{"conn_type":"http","host":"h","login":"u","password":"p","extra":""}"#,
        )
        .unwrap();
        assert_eq!(json_empty_extra.is_extra_encrypted, Some(false));

        let uri_no_query = parse_env_connection("c", "http://u:p@h").unwrap();
        assert_eq!(uri_no_query.is_extra_encrypted, None);

        let uri_empty_extra = parse_env_connection("c", "http://u:p@h/?__extra__=").unwrap();
        assert_eq!(uri_empty_extra.is_extra_encrypted, Some(false));

        // JSON envelope delegating to URI uses the URI path (not JSON-body flags).
        let json_uri_no_query = parse_env_connection("c", r#"{"uri":"http://u:p@h"}"#).unwrap();
        assert_eq!(json_uri_no_query.extra, None);
        assert_eq!(json_uri_no_query.is_extra_encrypted, None);

        let json_uri_empty_extra =
            parse_env_connection("c", r#"{"uri":"http://u:p@h/?__extra__="}"#).unwrap();
        assert_eq!(json_uri_empty_extra.extra.as_deref(), Some(""));
        assert_eq!(json_uri_empty_extra.is_extra_encrypted, Some(false));

        // With an extra, the flag follows the Fernet configuration on both paths.
        for value in [
            r#"{"conn_type":"http","host":"h","extra":"{\"a\":1}"}"#,
            "http://u:p@h/?a=1",
        ] {
            for has_key in [false, true] {
                let conn = parse_env_connection_keyed("c", value, has_key).unwrap();
                assert_eq!(conn.is_extra_encrypted, Some(has_key), "{value}");
            }
        }
    }

    #[test]
    fn default_connections_are_the_3_4_1_internal_list() {
        let rows: Vec<DefaultConnectionRow> =
            serde_json::from_str(DEFAULT_CONNECTIONS_JSON).unwrap();
        assert_eq!(rows.len(), 62);
        let mut ids: Vec<&str> = rows.iter().map(|row| row.conn_id.as_str()).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), 62);
        let ydb = rows
            .iter()
            .find(|row| row.conn_id == "ydb_default")
            .unwrap();
        assert_eq!(ydb.extra.as_deref(), Some(r#"{"database": "/local"}"#));
        let sqlite = rows
            .iter()
            .find(|row| row.conn_id == "sqlite_default")
            .unwrap();
        assert_eq!(sqlite.host.as_deref(), Some("/tmp/sqlite_default.db"));
        let airflow_db = rows.iter().find(|row| row.conn_id == "airflow_db").unwrap();
        assert_eq!(airflow_db.password.as_deref(), Some(""));
    }

    #[test]
    fn validate_key_matches_python_messages() {
        assert!(validate_key("ok_id-1.x", 200).is_ok());
        assert_eq!(
            validate_key("bad key", 200).unwrap_err(),
            "The key 'bad key' has to be made of alphanumeric characters, dashes, dots and underscores exclusively"
        );
        assert_eq!(
            validate_key(&"a".repeat(201), 200).unwrap_err(),
            "The key has to be less than 200 characters, not 201"
        );
    }
}
