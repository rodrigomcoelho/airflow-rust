//! `DagBundleModel.render_url` (`models/dagbundle.py`): the "view this version" link of a bundle,
//! from the signed template the dag processor stored.
//!
//! `{name}` fields over strings and integers, and `{name:.7}` over strings, are rendered here.
//! Anything else of `str.format` (other format specs, conversion, attribute, index, other value
//! types) goes to the metadata child, which calls the reference's own `render_url`.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

use serde_json::{Map, Value};
use sqlx::{PgExecutor, Row};

use crate::dag_versions::DagVersion;

/// The signed and unsigned templates and their parameters, per bundle that has one.
#[derive(Debug, Default)]
pub struct BundleLinks(HashMap<String, Template>);

#[derive(Debug)]
struct Template {
    signed: String,
    url: String,
    params: Map<String, Value>,
}

#[derive(Debug, PartialEq)]
enum Rendered {
    Url(String),
    NoLink,
    NeedsPython,
}

/// Child answers, keyed by the whole request: the rendering depends on nothing else.
/// shortcut: one child per new (template, version) and a full reset at 10 000 entries; batch the
/// versions into one child call if such templates get common.
static FROM_CHILD: LazyLock<Mutex<HashMap<String, Option<String>>>> =
    LazyLock::new(Default::default);

impl BundleLinks {
    pub async fn load<'e>(
        executor: impl PgExecutor<'e>,
        mut names: Vec<&str>,
    ) -> Result<Self, sqlx::Error> {
        names.sort_unstable();
        names.dedup();
        let secret = airflow_config::get("core", "fernet_key").unwrap_or_default();
        if names.is_empty() || secret.is_empty() {
            return Ok(Self::default());
        }
        let rows = sqlx::query(
            "select name, signed_url_template, template_params from dag_bundle \
             where name = any($1) and signed_url_template is not null",
        )
        .bind(names)
        .fetch_all(executor)
        .await?;
        let mut links = HashMap::new();
        for row in &rows {
            let name: String = row.try_get("name")?;
            let signed: String = row.try_get("signed_url_template")?;
            let params: Option<Value> = row.try_get("template_params")?;
            if let Some(template) = unsign(&secret, &name, &signed) {
                let params = match params {
                    Some(Value::Object(params)) => params,
                    _ => Map::new(),
                };
                links.insert(
                    name,
                    Template {
                        signed,
                        url: template,
                        params,
                    },
                );
            }
        }
        Ok(Self(links))
    }

    pub async fn url(
        &self,
        bundle_name: Option<&str>,
        version: Option<&str>,
    ) -> Result<Option<String>, sqlx::Error> {
        let Some((name, template)) = bundle_name.and_then(|name| self.0.get_key_value(name)) else {
            return Ok(None);
        };
        match format(&template.url, &template.params, version) {
            Rendered::Url(url) => Ok(Some(url)),
            Rendered::NoLink => Ok(None),
            // As `render_url`, which answers no link when it cannot render: one bad template
            // must not fail the whole list.
            Rendered::NeedsPython => {
                Ok(from_child(name, template, version)
                    .await
                    .unwrap_or_else(|err| {
                        eprintln!("bundle url of {name}: {err}");
                        None
                    }))
            }
        }
    }
}

/// Sets `bundle_url` on each version from its bundle's template.
pub(crate) async fn fill<'e>(
    executor: impl PgExecutor<'e>,
    versions: &mut [DagVersion],
) -> Result<(), sqlx::Error> {
    let names = versions
        .iter()
        .filter_map(|v| v.bundle_name.as_deref())
        .collect();
    let links = BundleLinks::load(executor, names).await?;
    for version in versions {
        version.bundle_url = links
            .url(
                version.bundle_name.as_deref(),
                version.bundle_version.as_deref(),
            )
            .await?;
    }
    Ok(())
}

/// `_unsign_url`: the signed payload names the bundle it was made for.
fn unsign(secret: &str, bundle_name: &str, signed: &str) -> Option<String> {
    let payload = crate::dag_list::url_safe_loads(secret, signed).ok()?;
    (payload.get("bundle_name")?.as_str()? == bundle_name)
        .then(|| payload.get("url")?.as_str().map(str::to_string))
        .flatten()
}

async fn from_child(
    name: &str,
    template: &Template,
    version: Option<&str>,
) -> Result<Option<String>, String> {
    let request = serde_json::json!({
        "mode": "bundle_url",
        "name": name,
        "signed_url_template": template.signed,
        "template_params": template.params,
        "version": version,
    });
    let key = request.to_string();
    if let Some(url) = FROM_CHILD.lock().ok().and_then(|c| c.get(&key).cloned()) {
        return Ok(url);
    }
    let answer = crate::metadata::run_child(&request).await?;
    let url = match answer.get("url") {
        Some(Value::String(url)) => Some(url.clone()),
        Some(Value::Null) => None,
        _ => return Err("metadata child: no bundle url in the answer".to_string()),
    };
    if let Ok(mut cache) = FROM_CHILD.lock() {
        if cache.len() >= 10_000 {
            cache.clear();
        }
        cache.insert(key, url.clone());
    }
    Ok(url)
}

/// `url_template.format(**params, version=version)`, for the fields rendered natively.
fn format(template: &str, params: &Map<String, Value>, version: Option<&str>) -> Rendered {
    let mut out = String::new();
    let mut chars = template.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '{' | '}' if chars.next_if_eq(&c).is_some() => out.push(c),
            '}' => return Rendered::NoLink,
            '{' => {
                let mut field = String::new();
                loop {
                    match chars.next() {
                        Some('}') => break,
                        Some(other) => field.push(other),
                        None => return Rendered::NoLink,
                    }
                }
                // `{version:.7}`, the short commit id: the one spec rendered here.
                let precision = field.split_once(":.").and_then(|(name, digits)| {
                    let digits_only = digits.bytes().all(|b| b.is_ascii_digit());
                    let precision = digits.parse::<usize>().ok().filter(|_| digits_only)?;
                    Some((name.len(), precision))
                });
                if let Some((end, _)) = precision {
                    field.truncate(end);
                }
                if field.contains([':', '!', '.', '[']) {
                    return Rendered::NeedsPython;
                }
                // `{}` and `{0}` are positional, and there are no positional arguments.
                if field.chars().all(|c| c.is_ascii_digit()) {
                    return Rendered::NoLink;
                }
                let value = if field == "version" {
                    version.map(str::to_string)
                } else {
                    match params.get(&field) {
                        Some(Value::String(value)) => Some(value.clone()),
                        // Python refuses a precision on an integer.
                        Some(Value::Number(value)) if !value.is_f64() && precision.is_none() => {
                            Some(value.to_string())
                        }
                        // Python prints floats, booleans, null and containers its own way.
                        Some(_) => return Rendered::NeedsPython,
                        None => None,
                    }
                };
                match value {
                    Some(value) => match precision {
                        Some((_, limit)) => out.extend(value.chars().take(limit)),
                        None => out.push_str(&value),
                    },
                    None => return Rendered::NoLink,
                }
            }
            other => out.push(other),
        }
    }
    Rendered::Url(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_like_str_format() {
        let params = serde_json::json!({"subdir": "dags"});
        let params = params.as_object().unwrap();
        assert_eq!(
            format(
                "https://h/tree/{version}/{subdir}?q={{x}}",
                params,
                Some("abc")
            ),
            Rendered::Url("https://h/tree/abc/dags?q={x}".to_string())
        );
        assert_eq!(
            format("https://h/{subdir}", params, None),
            Rendered::Url("https://h/dags".to_string())
        );
        assert_eq!(
            format(
                "https://h/{version:.7}/{subdir:.99}",
                params,
                Some("0123456789")
            ),
            Rendered::Url("https://h/0123456/dags".to_string())
        );
        for template in [
            "{version}",
            "{version:.7}",
            "{missing}",
            "{}",
            "{0}",
            "}",
            "{subdir",
        ] {
            assert_eq!(
                format(template, params, None),
                Rendered::NoLink,
                "{template}"
            );
        }
        for template in [
            "{subdir!r}",
            "{version:>8}",
            "{version:.+7}",
            "{version.upper}",
            "{subdir[0]}",
        ] {
            assert_eq!(
                format(template, params, None),
                Rendered::NeedsPython,
                "{template}"
            );
        }
    }

    #[test]
    fn a_template_signed_for_another_bundle_is_refused() {
        let signed = crate::dag_list::url_safe_dumps(
            "key",
            r#"{"url":"https://h/{version}","bundle_name":"git"}"#,
        );
        assert_eq!(
            unsign("key", "git", &signed).as_deref(),
            Some("https://h/{version}")
        );
        assert_eq!(unsign("key", "other", &signed), None);
        assert_eq!(unsign("wrong", "git", &signed), None);
    }
}
