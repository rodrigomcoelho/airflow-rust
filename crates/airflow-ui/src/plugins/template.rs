//! `{DAG_ID}`-style token substitution for plugin-supplied URLs and iframe hrefs.
//!
//! Source: `airflow-core/src/airflow/ui/src/utils/pluginTemplate.ts` (Airflow 3.4.0). A token
//! the caller has no value for is left in the string verbatim rather than replaced with an empty
//! string, so a half-resolved URL fails visibly instead of quietly pointing elsewhere.
//!
//! Values are encoded like JavaScript's `encodeURIComponent`, not like a form body: a space is
//! `%20`, not `+`, and `!'()*-._~` stay literal. The token list and order are upstream's.

/// The entity identifiers a plugin-supplied URL can interpolate.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TemplateTokens {
    pub asset_id: Option<String>,
    pub asset_uri: Option<String>,
    pub dag_id: Option<String>,
    pub map_index: Option<String>,
    pub region_id: Option<String>,
    pub region_index: Option<String>,
    pub run_id: Option<String>,
    pub task_id: Option<String>,
}

/// One token and the field that supplies its value.
type Token = (&'static str, fn(&TemplateTokens) -> Option<&str>);

const TOKENS: &[Token] = &[
    ("{DAG_ID}", |tokens| tokens.dag_id.as_deref()),
    ("{RUN_ID}", |tokens| tokens.run_id.as_deref()),
    ("{TASK_ID}", |tokens| tokens.task_id.as_deref()),
    ("{MAP_INDEX}", |tokens| tokens.map_index.as_deref()),
    ("{REGION_ID}", |tokens| tokens.region_id.as_deref()),
    ("{REGION_INDEX}", |tokens| tokens.region_index.as_deref()),
    ("{ASSET_ID}", |tokens| tokens.asset_id.as_deref()),
    ("{ASSET_URI}", |tokens| tokens.asset_uri.as_deref()),
];

/// Substitute every token occurrence; leave tokens without a value in place.
pub fn apply_plugin_template(template: &str, tokens: &TemplateTokens) -> String {
    let mut result = template.to_string();
    for (token, value) in TOKENS {
        if let Some(value) = value(tokens) {
            result = result.replace(token, &encode_uri_component(value));
        }
    }
    result
}

/// JavaScript's `encodeURIComponent`, byte for byte.
///
/// The unreserved set is `A-Z a-z 0-9 - _ . ! ~ * ' ( )`; everything else is UTF-8 percent
/// encoded. This is the exact set V8 uses, which matters for run ids and asset URIs that carry
/// `:`, `/`, `+` or a space.
pub fn encode_uri_component(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'!'
            | b'~'
            | b'*'
            | b'\''
            | b'('
            | b')' => encoded.push(char::from(byte)),
            _ => {
                encoded.push('%');
                encoded.push(
                    char::from_digit(u32::from(byte >> 4), 16)
                        .unwrap_or('0')
                        .to_ascii_uppercase(),
                );
                encoded.push(
                    char::from_digit(u32::from(byte & 0x0f), 16)
                        .unwrap_or('0')
                        .to_ascii_uppercase(),
                );
            }
        }
    }
    encoded
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tokens() -> TemplateTokens {
        TemplateTokens {
            asset_id: Some("asset:1".into()),
            asset_uri: Some("s3://bucket/key".into()),
            dag_id: Some("etl".into()),
            map_index: Some("-1".into()),
            region_id: Some("11111111-1111-4111-8111-111111111111".into()),
            region_index: Some("3".into()),
            run_id: Some("manual__2026-12-04T00:00:00+00:00".into()),
            task_id: Some("consume".into()),
        }
    }

    #[test]
    fn substitutes_every_token() {
        let result = apply_plugin_template(
            "/d/{DAG_ID}/r/{RUN_ID}/t/{TASK_ID}/m/{MAP_INDEX}/g/{REGION_ID}/{REGION_INDEX}/a/{ASSET_ID}?uri={ASSET_URI}",
            &tokens(),
        );
        assert_eq!(
            result,
            "/d/etl/r/manual__2026-12-04T00%3A00%3A00%2B00%3A00/t/consume/m/-1/g/11111111-1111-4111-8111-111111111111/3/a/asset%3A1?uri=s3%3A%2F%2Fbucket%2Fkey"
        );
    }

    #[test]
    fn substitutes_every_occurrence() {
        let tokens = TemplateTokens {
            dag_id: Some("etl".into()),
            ..Default::default()
        };
        assert_eq!(
            apply_plugin_template("/{DAG_ID}/runs/{DAG_ID}", &tokens),
            "/etl/runs/etl"
        );
    }

    #[test]
    fn leaves_a_token_without_a_value_in_place() {
        let tokens = TemplateTokens {
            dag_id: Some("etl".into()),
            ..Default::default()
        };
        assert_eq!(
            apply_plugin_template("/{DAG_ID}/{RUN_ID}", &tokens),
            "/etl/{RUN_ID}"
        );
        assert_eq!(
            apply_plugin_template("/x/{REGION_ID}/{REGION_INDEX}", &tokens),
            "/x/{REGION_ID}/{REGION_INDEX}"
        );
    }

    #[test]
    fn percent_encodes_like_encode_uri_component() {
        assert_eq!(encode_uri_component("team/etl?x=1"), "team%2Fetl%3Fx%3D1");
        assert_eq!(
            encode_uri_component("s3://bucket/key"),
            "s3%3A%2F%2Fbucket%2Fkey"
        );
        assert_eq!(encode_uri_component("a b"), "a%20b");
        assert_eq!(encode_uri_component("-_.!~*'()"), "-_.!~*'()");
        assert_eq!(encode_uri_component("á"), "%C3%A1");
    }

    #[test]
    fn a_template_without_tokens_is_untouched() {
        assert_eq!(
            apply_plugin_template("/static/page", &tokens()),
            "/static/page"
        );
    }
}
