//! `external_views`: the iframe plugin surface.
//!
//! Sources: `airflow-core/src/airflow/ui/src/pages/Iframe.tsx` and
//! `hooks/useIframeUrlSync.ts` (Airflow 3.4.0).
//!
//! - an entity-destination view (anything but `nav`) gets its `href` template substituted with the
//!   current identifiers; a nav view keeps its href and is deep-linkable under
//!   `/plugin/<page>/<inner path>`.
//! - the sandbox flags are upstream's: `allow-forms` by default, and the permissive
//!   `allow-scripts allow-same-origin allow-forms allow-downloads` set that `ExternalView` passes
//!   because plugin content is deployment content, not user content.
//! - only nav views sync the framed page's path into the address bar; an embedded view is
//!   context-scoped and stays where the plugin put it.
//! - a crafted address-bar path is never allowed to send the frame off-origin. The deep link is
//!   built from the route splat, one encoded segment at a time.

use dioxus::prelude::*;
use url::Url;

use crate::plugins::island::{self, slot_id};
use crate::plugins::props::PluginParams;
use crate::plugins::template::{TemplateTokens, apply_plugin_template};
use crate::plugins::types::{ExternalView, ExternalViewDestination};

/// The sandbox used by `Iframe` when a caller does not override it (`Iframe.tsx:34`).
pub const DEFAULT_SANDBOX: &str = "allow-forms";

/// The permissive sandbox `ExternalView` passes (`ExternalView.tsx:70-79`).
pub const EXTERNAL_VIEW_SANDBOX: &str =
    "allow-scripts allow-same-origin allow-forms allow-downloads";

/// Substituted href for an entity-scoped view; the nav href is used as written.
pub fn entry_src(view: &ExternalView, params: &PluginParams) -> String {
    let mut src = view.href.clone();
    if view
        .destination
        .is_some_and(|destination| destination != ExternalViewDestination::Nav)
    {
        src = apply_plugin_template(
            &src,
            &TemplateTokens {
                asset_id: params.asset_id.clone(),
                asset_uri: params.asset_uri.clone(),
                dag_id: params.dag_id.clone(),
                map_index: params.map_index.clone(),
                run_id: params.run_id.clone(),
                task_id: params.task_id.clone(),
                ..Default::default()
            },
        );
    }
    normalize_absolute(&src)
}

fn normalize_absolute(src: &str) -> String {
    if src.starts_with("http://") || src.starts_with("https://") {
        Url::parse(src)
            .map(|url| url.to_string())
            .unwrap_or_else(|_| src.to_string())
    } else {
        src.to_string()
    }
}

/// The inner path a nav view is deep-linked to, or `None` when the URL names no page.
///
/// The segments come from the router, already decoded. Each is re-encoded so a value containing
/// `/` stays one segment; `//` and backslashes are rejected because a browser would read them as
/// an authority or a path separator.
pub fn deep_link(params: &PluginParams) -> Option<String> {
    if params.splat.is_empty() {
        return None;
    }
    let mut path = String::new();
    for segment in &params.splat {
        if segment.contains('\\') {
            return None;
        }
        path.push('/');
        path.push_str(&crate::plugins::template::encode_uri_component(segment));
    }
    if let Some(search) = params.search.as_deref().filter(|search| !search.is_empty()) {
        path.push('?');
        path.push_str(search.trim_start_matches('?'));
    }
    if let Some(hash) = params.hash.as_deref().filter(|hash| !hash.is_empty()) {
        path.push('#');
        path.push_str(hash.trim_start_matches('#'));
    }
    (!path.starts_with("//")).then_some(path)
}

/// The `src` the iframe renders with on SSR and the first client render.
pub fn initial_src(view: &ExternalView, params: &PluginParams) -> String {
    let is_nav_view = view
        .destination
        .is_none_or(|destination| destination == ExternalViewDestination::Nav);
    if is_nav_view {
        deep_link(params).unwrap_or_else(|| entry_src(view, params))
    } else {
        entry_src(view, params)
    }
}

fn sync_script(id: &str, page: &str, params: &PluginParams, base_path: &str) -> String {
    // shortcut: address-bar sync uses `history.replaceState`, so the Dioxus router does not
    // observe the new URL until the next navigation/reload; upgrade to a router bridge when a
    // plugin iframe needs to hand navigation back to the SPA.
    let id = serde_json::to_string(id).unwrap_or_else(|_| "\"\"".into());
    let page = serde_json::to_string(page).unwrap_or_else(|_| "\"\"".into());
    let base = base_path.trim_end_matches('/');
    let base = if base == "/" { "" } else { base };
    let base = serde_json::to_string(base).unwrap_or_else(|_| "\"\"".into());
    let synced = deep_link(params)
        .map(|path| serde_json::to_string(&path).unwrap_or_else(|_| "null".into()))
        .unwrap_or_else(|| "null".into());
    format!(
        "(() => {{\
           const frame = document.getElementById({id});\
           if (!frame) return;\
           if (frame.__airflowPluginSync) return;\
           frame.__airflowPluginSync = true;\
           const page = {page};\
           const base = {base};\
           let synced = {synced};\
           const update = () => {{\
             try {{\
               const {{ pathname, search, hash, href }} = frame.contentWindow.location;\
               if (href === 'about:blank') return;\
               const key = pathname + search + hash;\
               if (key === synced) return;\
               synced = key;\
               history.replaceState(history.state, '', base + '/plugin/' + encodeURIComponent(page) + key);\
             }} catch (error) {{}}\
           }};\
           frame.addEventListener('load', update);\
           update();\
         }})();"
    )
}

/// An `external_views` iframe.
#[component]
pub fn Iframe(
    external_view: ExternalView,
    #[props(default)] params: PluginParams,
    #[props(default = DEFAULT_SANDBOX.to_string())] sandbox: String,
    #[props(default = airflow_ui_api::base_path().to_string())] base_path: String,
) -> Element {
    let is_nav_view = external_view
        .destination
        .is_none_or(|destination| destination == ExternalViewDestination::Nav);
    let src = initial_src(&external_view, &params);
    let id = slot_id("iframe", &external_view.name, params.page.as_deref());
    let page = params.page.clone().unwrap_or_default();
    let mount = if is_nav_view {
        sync_script(&id, &page, &params, &base_path)
    } else {
        String::new()
    };
    use_effect(move || {
        if !mount.is_empty() {
            island::run(mount.clone());
        }
    });

    rsx! {
        iframe {
            id,
            class: "airflow-plugin-frame",
            "sandbox": sandbox,
            src,
            title: external_view.name.clone(),
            style: "border:none;display:block;height:100%;width:100%;",
            "data-plugin-iframe": external_view.name.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view(destination: Option<ExternalViewDestination>) -> ExternalView {
        ExternalView {
            name: "Embedded".into(),
            href: "/fixture/embedded?dag={DAG_ID}&run={RUN_ID}&task={TASK_ID}".into(),
            destination,
            ..Default::default()
        }
    }

    fn params() -> PluginParams {
        PluginParams {
            dag_id: Some("etl".into()),
            map_index: Some("-1".into()),
            page: Some("fixture".into()),
            run_id: Some("manual__1".into()),
            ..Default::default()
        }
    }

    fn task_params() -> PluginParams {
        PluginParams {
            task_id: Some("consume".into()),
            ..params()
        }
    }

    #[test]
    fn a_nav_view_keeps_its_href() {
        assert_eq!(
            entry_src(&view(Some(ExternalViewDestination::Nav)), &params()),
            "/fixture/embedded?dag={DAG_ID}&run={RUN_ID}&task={TASK_ID}"
        );
        assert_eq!(
            initial_src(&view(None), &params()),
            "/fixture/embedded?dag={DAG_ID}&run={RUN_ID}&task={TASK_ID}"
        );
    }

    #[test]
    fn an_entity_view_substitutes_the_identifiers() {
        assert_eq!(
            entry_src(&view(Some(ExternalViewDestination::DagRun)), &params()),
            "/fixture/embedded?dag=etl&run=manual__1&task={TASK_ID}"
        );
        assert_eq!(
            entry_src(
                &view(Some(ExternalViewDestination::TaskInstance)),
                &task_params()
            ),
            "/fixture/embedded?dag=etl&run=manual__1&task=consume"
        );
    }

    #[test]
    fn absolute_urls_are_normalized_like_new_url() {
        let mut absolute = view(Some(ExternalViewDestination::Nav));
        absolute.href = "https://example.com".into();
        assert_eq!(entry_src(&absolute, &params()), "https://example.com/");
    }

    #[test]
    fn a_deep_link_encodes_each_segment() {
        let params = PluginParams {
            splat: vec!["a/b".into(), "c d".into()],
            search: Some("?x=1".into()),
            hash: Some("#note".into()),
            ..Default::default()
        };
        assert_eq!(deep_link(&params).as_deref(), Some("/a%2Fb/c%20d?x=1#note"));
        assert_eq!(initial_src(&view(None), &params), "/a%2Fb/c%20d?x=1#note");
    }

    #[test]
    fn a_backslash_segment_is_not_deep_linkable() {
        let params = PluginParams {
            splat: vec!["..\\evil".into()],
            ..Default::default()
        };
        assert_eq!(deep_link(&params), None);
    }

    #[test]
    fn ssr_renders_the_upstream_attributes() {
        let html = dioxus_ssr::render_element(rsx! {
            Iframe {
                external_view: view(Some(ExternalViewDestination::Dag)),
                params: params(),
                sandbox: EXTERNAL_VIEW_SANDBOX.to_string(),
            }
        });
        assert!(html.contains(r#"title="Embedded""#), "{html}");
        assert!(
            html.contains(
                r#"sandbox="allow-scripts allow-same-origin allow-forms allow-downloads""#
            ),
            "{html}"
        );
        assert!(
            html.contains(
                r#"src="/fixture/embedded?dag=etl&#38;run=manual__1&#38;task={TASK_ID}""#
            ),
            "{html}"
        );
        assert!(html.contains("border:none"));
        assert!(html.contains(r#"data-plugin-iframe="Embedded""#));
        assert!(
            !html.contains("history.replaceState"),
            "sync runs client-side"
        );
    }
}
