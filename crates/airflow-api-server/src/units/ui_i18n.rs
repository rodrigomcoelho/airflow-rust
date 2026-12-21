//! Native `/static/i18n` responses: the plugin language manifest and locale bundles.
//!
//! Mirrors `core_api/app.py:init_ui_translation_views` plus the static `/static/i18n/locales`
//! mount: the 21 bundled 3.4.1 locales are served from the embedded files, plugin translations
//! (collected once at startup through the metadata child into the `ui_translations` mode) are
//! deep-merged over the bundled JSON with `json.dumps` formatting, and a new plugin language gets
//! every namespace (an omitted one answers `{}`). Language and locale routes stay unauthenticated
//! because the UI loads them before login.

use std::sync::OnceLock;

use axum::body::Body;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use md5::{Digest, Md5};
use serde_json::{Map, Value, json};

static PLUGIN_TRANSLATIONS: OnceLock<Map<String, Value>> = OnceLock::new();
static NO_PLUGIN_TRANSLATIONS: OnceLock<Map<String, Value>> = OnceLock::new();

/// Loads the plugin-contributed UI translations once at server startup, like Airflow builds the
/// translation routes from `plugins_manager.get_ui_translations()` at api-server startup.
///
/// A missing or failing child leaves the embedded bundles and an empty plugin list in place; the
/// request path never proxies these routes to the fallback.
pub async fn init() {
    let translations = match airflow_dags::ui_translations().await {
        Ok(translations) => translations,
        Err(error) => {
            eprintln!(
                "airflow: UI plugin translations unavailable, serving embedded locales: {error}"
            );
            Map::new()
        }
    };
    let _ = PLUGIN_TRANSLATIONS.set(translations);
}

fn plugin_translations() -> &'static Map<String, Value> {
    PLUGIN_TRANSLATIONS
        .get()
        .unwrap_or_else(|| NO_PLUGIN_TRANSLATIONS.get_or_init(Map::new))
}

/// Answers `/static/i18n/languages.json` and `/static/i18n/locales/*`; `None` leaves every other
/// `/static` path to the existing static/dist handling.
pub fn serve(path: &str, headers: &HeaderMap) -> Option<Response> {
    serve_with(path, headers, plugin_translations())
}

fn serve_with(path: &str, headers: &HeaderMap, plugins: &Map<String, Value>) -> Option<Response> {
    if path == "i18n/languages.json" {
        return Some(languages_response(plugins));
    }
    let rest = path.strip_prefix("i18n/locales/")?;
    let Some(relative) = rest.strip_suffix(".json") else {
        return Some(super::airflow_ui::not_found());
    };
    let Some((language, namespace)) = relative.split_once('/') else {
        return Some(super::airflow_ui::not_found());
    };
    if language.is_empty() || namespace.is_empty() || namespace.contains('/') {
        return Some(super::airflow_ui::not_found());
    }
    Some(locale_response(language, namespace, headers, plugins))
}

fn languages_response(plugins: &Map<String, Value>) -> Response {
    let mut languages: Vec<&str> = plugins.keys().map(String::as_str).collect();
    languages.sort_unstable();
    let body = serde_json::to_string(&json!({ "languages": languages }))
        .expect("serializing the plugin language list");
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "application/json"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        body,
    )
        .into_response()
}

fn locale_response(
    language: &str,
    namespace: &str,
    headers: &HeaderMap,
    plugins: &Map<String, Value>,
) -> Response {
    let plugin_namespaces = plugins.get(language).and_then(Value::as_object);

    if airflow_ui_i18n::is_bundled_language(language) {
        if valid_segment(language)
            && let Some(namespaces) = plugin_namespaces
            && valid_segment(namespace)
            && let Some(keys) = namespaces.get(namespace)
        {
            return json_with_etag(merged_body(language, namespace, keys).into_bytes(), headers);
        }
        return match airflow_ui_i18n::embedded_bundle(language, namespace) {
            Some(raw) => json_with_etag(raw.as_bytes().to_vec(), headers),
            None => super::airflow_ui::not_found(),
        };
    }

    // A plugin-contributed language has no bundled files: every regex-valid namespace is served
    // (empty `{}` for the omitted ones so i18next falls back to English).
    if valid_segment(language)
        && let Some(namespaces) = plugin_namespaces
    {
        if !valid_segment(namespace) {
            return error_not_found();
        }
        let body = match namespaces.get(namespace) {
            Some(keys) => merged_body(language, namespace, keys).into_bytes(),
            None => b"{}".to_vec(),
        };
        return json_with_etag(body, headers);
    }

    super::airflow_ui::not_found()
}

/// `_I18N_SEGMENT = re.compile(r"^[A-Za-z0-9_-]+$")` (`app.py:45`).
fn valid_segment(segment: &str) -> bool {
    !segment.is_empty()
        && segment
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

fn error_not_found() -> Response {
    (
        StatusCode::NOT_FOUND,
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"error":"Not found"}"#,
    )
        .into_response()
}

fn json_with_etag(body: Vec<u8>, headers: &HeaderMap) -> Response {
    let etag = etag_for(&body);
    if headers
        .get(header::IF_NONE_MATCH)
        .and_then(|value| value.to_str().ok())
        == Some(etag.as_str())
    {
        return Response::builder()
            .status(StatusCode::NOT_MODIFIED)
            .header(header::ETAG, etag)
            .body(Body::empty())
            .expect("valid 304 response");
    }
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ETAG, etag)
        .body(Body::from(body))
        .expect("valid JSON response")
}

fn etag_for(body: &[u8]) -> String {
    let digest = Md5::digest(body);
    let hex: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("\"{hex}\"")
}

fn merged_body(language: &str, namespace: &str, keys: &Value) -> String {
    let base = airflow_ui_i18n::embedded_bundle(language, namespace)
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .unwrap_or_else(|| Value::Object(Map::new()));
    airflow_daghash::python_json(&merge_translations(base, keys))
}

/// `plugins_manager.merge_translations`: deep-merge `overrides` onto `base` preserving dict order.
fn merge_translations(base: Value, overrides: &Value) -> Value {
    let Value::Object(overrides) = overrides else {
        return base;
    };
    let mut merged = match base {
        Value::Object(map) => map,
        _ => Map::new(),
    };
    for (key, value) in overrides {
        let next = match (merged.get(key), value) {
            (Some(Value::Object(existing)), Value::Object(_)) => {
                merge_translations(Value::Object(existing.clone()), value)
            }
            _ => value.clone(),
        };
        merged.insert(key.clone(), next);
    }
    Value::Object(merged)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    async fn serve_parts(
        path: &str,
        if_none_match: Option<&str>,
        plugins: &Map<String, Value>,
    ) -> (StatusCode, HeaderMap, Vec<u8>) {
        let mut headers = HeaderMap::new();
        if let Some(value) = if_none_match {
            headers.insert(header::IF_NONE_MATCH, HeaderValue::from_str(value).unwrap());
        }
        let response = serve_with(path, &headers, plugins).expect("i18n route");
        let status = response.status();
        let response_headers = response.headers().clone();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        (status, response_headers, body.to_vec())
    }

    fn plugins(value: Value) -> Map<String, Value> {
        value.as_object().expect("object").clone()
    }

    fn header(headers: &HeaderMap, name: header::HeaderName) -> &str {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
    }

    #[tokio::test]
    async fn lists_plugin_languages_sorted_with_no_cache() {
        let plugins = plugins(json!({
            "eo": {"common": {"greeting": "Saluton"}},
            "en": {"common": {"a": "A"}}
        }));

        let (status, headers, body) = serve_parts("i18n/languages.json", None, &plugins).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(header(&headers, header::CONTENT_TYPE), "application/json");
        assert_eq!(header(&headers, header::CACHE_CONTROL), "no-cache");
        assert_eq!(body, br#"{"languages":["en","eo"]}"#);
    }

    #[tokio::test]
    async fn empty_language_list_matches_upstream() {
        let (status, headers, body) = serve_parts("i18n/languages.json", None, &Map::new()).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(header(&headers, header::CACHE_CONTROL), "no-cache");
        assert_eq!(body, br#"{"languages":[]}"#);
    }

    #[tokio::test]
    async fn serves_embedded_bundles_byte_for_byte_with_etag() {
        let raw = airflow_ui_i18n::embedded_bundle("ar", "common").unwrap();
        let (status, headers, body) =
            serve_parts("i18n/locales/ar/common.json", None, &Map::new()).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(header(&headers, header::CONTENT_TYPE), "application/json");
        assert_eq!(body, raw.as_bytes());
        let etag = header(&headers, header::ETAG).to_string();
        assert_eq!(etag, etag_for(body.as_slice()));

        let (status, headers, body) =
            serve_parts("i18n/locales/ar/common.json", Some(&etag), &Map::new()).await;
        assert_eq!(status, StatusCode::NOT_MODIFIED);
        assert_eq!(header(&headers, header::ETAG), etag);
        assert!(body.is_empty());
    }

    #[tokio::test]
    async fn deep_merges_a_bundled_language_override() {
        let plugins = plugins(json!({
            "en": {"common": {"appearance": {"darkMode": "Dunkel"}, "newKey": "Neu"}}
        }));

        let (status, _headers, body) =
            serve_parts("i18n/locales/en/common.json", None, &plugins).await;
        assert_eq!(status, StatusCode::OK);
        let body = String::from_utf8(body).unwrap();
        let parsed: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["appearance"]["darkMode"], "Dunkel");
        assert_eq!(parsed["appearance"]["appearance"], "Appearance");
        assert_eq!(parsed["appearance"]["lightMode"], "Light Mode");
        assert_eq!(parsed["admin"]["Config"], "Config");
        assert_eq!(parsed["newKey"], "Neu");
        assert!(body.ends_with("\"newKey\": \"Neu\"}"));

        // A namespace the plugin does not touch keeps the bundled file untouched.
        let raw = airflow_ui_i18n::embedded_bundle("en", "dags").unwrap();
        let (_, _, body) = serve_parts("i18n/locales/en/dags.json", None, &plugins).await;
        assert_eq!(body, raw.as_bytes());
    }

    #[test]
    fn merge_matches_python_order_and_formatting() {
        let merged = merge_translations(
            json!({"a": "base", "nested": {"x": "bx", "deep": {"p": "bp", "q": "bq"}}}),
            &json!({"a": "override", "nested": {"deep": {"q": "oq"}}, "new": "n"}),
        );

        assert_eq!(
            airflow_daghash::python_json(&merged),
            r#"{"a": "override", "nested": {"x": "bx", "deep": {"p": "bp", "q": "oq"}}, "new": "n"}"#
        );
    }

    #[tokio::test]
    async fn new_plugin_language_serves_contributed_and_empty_namespaces() {
        let plugins = plugins(json!({"eo": {"common": {"greeting": "Saluton"}}}));

        let (status, headers, body) =
            serve_parts("i18n/locales/eo/common.json", None, &plugins).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, br#"{"greeting": "Saluton"}"#);
        assert_eq!(
            header(&headers, header::ETAG),
            etag_for(br#"{"greeting": "Saluton"}"#)
        );

        let (status, _, body) = serve_parts("i18n/locales/eo/dags.json", None, &plugins).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, b"{}");

        let (status, headers, body) =
            serve_parts("i18n/locales/eo/foo.bar.json", None, &plugins).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(header(&headers, header::CONTENT_TYPE), "application/json");
        assert_eq!(body, br#"{"error":"Not found"}"#);

        let (status, _headers, body) =
            serve_parts("i18n/locales/xx/common.json", None, &plugins).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body, br#"{"detail":"Not Found"}"#);
    }

    #[tokio::test]
    async fn skips_invalid_plugin_language_codes_and_missing_files() {
        let plugins = plugins(json!({"bad.code": {"common": {"a": "A"}}}));

        let (_, _, body) = serve_parts("i18n/languages.json", None, &plugins).await;
        assert_eq!(body, br#"{"languages":["bad.code"]}"#);
        let (status, _, body) =
            serve_parts("i18n/locales/bad.code/common.json", None, &plugins).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body, br#"{"detail":"Not Found"}"#);

        let (status, _, body) = serve_parts("i18n/locales/en/nope.json", None, &Map::new()).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body, br#"{"detail":"Not Found"}"#);
    }

    #[test]
    fn leaves_other_static_paths_to_the_existing_handler() {
        let headers = HeaderMap::new();
        assert!(serve_with("assets/index-abc.js", &headers, &Map::new()).is_none());
        assert!(serve_with("pin_32.png", &headers, &Map::new()).is_none());
        assert_eq!(
            serve_with("i18n/locales/en/common.txt", &headers, &Map::new())
                .expect("i18n prefix")
                .status(),
            StatusCode::NOT_FOUND
        );
    }
}
