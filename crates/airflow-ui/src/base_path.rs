//! The deployment's base path inside Dioxus: router URLs, injected scripts and server functions.
//!
//! Dioxus 0.7 only has a compile-time base path, and server functions panic with it. `[api]
//! base_url` is known at runtime, so the app wraps the renderer's history and document instead. The
//! front door strips the prefix before the request reaches the router and writes it in
//! [`META_NAME`] for the client. A root deployment installs no wrapper.

use std::rc::Rc;
use std::sync::Arc;

use dioxus::document::{
    Document, Eval, LinkProps, MetaProps, ScriptProps, StyleProps, document as current_document,
};
use dioxus::history::{History, history, provide_history_context};
use dioxus::prelude::provide_context;

pub use airflow_ui_api::{base_path, set_base_path, with_base};

/// The `<meta>` the front door adds to the page when the deployment has a base path.
pub const META_NAME: &str = "airflow-base-path";

/// Read [`META_NAME`] and point the server function client at the prefix. Must run before `launch`.
#[cfg(all(feature = "web", target_arch = "wasm32"))]
pub fn init_client() {
    let path = web_sys::window()
        .and_then(|window| window.document())
        .and_then(|document| {
            let selector = format!("meta[name=\"{META_NAME}\"]");
            document.query_selector(&selector).ok().flatten()
        })
        .and_then(|meta| meta.get_attribute("content"))
        .unwrap_or_default();
    set_base_path(&path);
    if !base_path().is_empty() {
        // The browser client only uses the path of this URL; the host just has to parse.
        let url = format!("http://localhost{}", base_path());
        dioxus::fullstack::set_server_url(url.leak());
    }
}

/// Wrap the history and document for everything below the calling component.
pub fn provide() {
    let base = base_path();
    if base.is_empty() {
        return;
    }
    provide_history_context(Rc::new(BasePathHistory {
        inner: history(),
        base,
    }));
    provide_context(Rc::new(BasePathDocument(current_document())) as Rc<dyn Document>);
}

/// Routes are unprefixed inside the app and prefixed in the browser.
struct BasePathHistory {
    inner: Rc<dyn History>,
    base: &'static str,
}

impl BasePathHistory {
    fn prefixed(&self, route: &str) -> String {
        format!("{}{route}", self.base)
    }
}

/// `/airflow/dags` -> `/dags`. A route outside the base is kept: the server already stripped it.
fn strip(base: &str, route: String) -> String {
    match route.strip_prefix(base) {
        Some(rest) if rest.starts_with('/') => rest.to_string(),
        Some(rest) if rest.is_empty() || rest.starts_with(['?', '#']) => format!("/{rest}"),
        _ => route,
    }
}

impl History for BasePathHistory {
    fn current_route(&self) -> String {
        strip(self.base, self.inner.current_route())
    }

    fn current_prefix(&self) -> Option<String> {
        Some(self.base.to_string())
    }

    fn can_go_back(&self) -> bool {
        self.inner.can_go_back()
    }

    fn go_back(&self) {
        self.inner.go_back();
    }

    fn can_go_forward(&self) -> bool {
        self.inner.can_go_forward()
    }

    fn go_forward(&self) {
        self.inner.go_forward();
    }

    fn push(&self, route: String) {
        self.inner.push(self.prefixed(&route));
    }

    fn replace(&self, route: String) {
        self.inner.replace(self.prefixed(&route));
    }

    fn external(&self, url: String) -> bool {
        self.inner.external(url)
    }

    fn updater(&self, callback: Arc<dyn Fn() + Send + Sync>) {
        self.inner.updater(callback);
    }

    fn include_prevent_default(&self) -> bool {
        self.inner.include_prevent_default()
    }
}

/// `asset!()` scripts (the dialog focus trap) resolve to `/assets/...`.
struct BasePathDocument(Rc<dyn Document>);

impl Document for BasePathDocument {
    fn eval(&self, js: String) -> Eval {
        self.0.eval(js)
    }

    fn set_title(&self, title: String) {
        self.0.set_title(title);
    }

    fn create_head_element(
        &self,
        name: &str,
        attributes: &[(&str, String)],
        contents: Option<String>,
    ) {
        self.0.create_head_element(name, attributes, contents);
    }

    fn create_meta(&self, props: MetaProps) {
        self.0.create_meta(props);
    }

    fn create_script(&self, mut props: ScriptProps) {
        props.src = props.src.map(with_base);
        self.0.create_script(props);
    }

    fn create_style(&self, props: StyleProps) {
        self.0.create_style(props);
    }

    fn create_link(&self, props: LinkProps) {
        self.0.create_link(props);
    }

    fn create_head_component(&self) -> bool {
        self.0.create_head_component()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dioxus::history::MemoryHistory;

    #[test]
    fn routes_are_unprefixed_inside_and_prefixed_outside() {
        let inner = Rc::new(MemoryHistory::with_initial_path("/airflow/dags?x=1#a"));
        let history = BasePathHistory {
            inner: inner.clone(),
            base: "/airflow",
        };
        assert_eq!(history.current_route(), "/dags?x=1#a");
        history.push("/pools".into());
        assert_eq!(inner.current_route(), "/airflow/pools");
        assert_eq!(history.current_route(), "/pools");
        history.replace("/?q=1".into());
        assert_eq!(inner.current_route(), "/airflow/?q=1");
        history.go_back();
        assert_eq!(history.current_route(), "/dags?x=1#a");
    }

    #[test]
    fn only_a_whole_segment_is_stripped() {
        for (route, expected) in [
            ("/airflow", "/"),
            ("/airflow?x=1", "/?x=1"),
            ("/airflow/", "/"),
            ("/airflowish/dags", "/airflowish/dags"),
            ("/dags", "/dags"),
        ] {
            assert_eq!(strip("/airflow", route.into()), expected, "{route}");
        }
    }
}
