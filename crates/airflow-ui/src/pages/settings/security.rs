//! `/security/:page/*`: the auth manager pages framed under the security route.
//!
//! Ports `pages/Security.tsx` and the same-origin deep-link sync of `hooks/useIframeUrlSync.ts`.
//! The link comes from the `extra_menu_items` the shell already reads from `/ui/auth/menus`; the
//! page key is the menu text lowercased with its first space replaced (`SecurityButton.tsx:38-70`).
//! The iframe is sandboxed exactly like the reference, and navigation inside it rewrites the
//! address bar under `/security/<page>` so a framed auth page stays deep-linkable. Leaving the
//! `/auth/` area sends the user home instead of nesting the app inside its own iframe.

use dioxus::document::Title;
use dioxus::prelude::*;

use crate::plugins::iframe::deep_link;
use crate::plugins::props::PluginParams;
use crate::shell::{ErrorPage, ExtraMenuItem, use_shell};

const SECURITY_CSS: &str = concat!(
    include_str!("preflight.css"),
    include_str!("security.css")
);

/// `SecurityButton.tsx`: the lowercased menu text with only the first space replaced.
pub(super) fn security_key(text: &str) -> String {
    text.to_lowercase().replacen(' ', "-", 1)
}

/// The menu item the route's `page` segment selects (`Security.tsx:70-73`).
pub(super) fn security_target<'a>(
    items: &'a [ExtraMenuItem],
    page: &str,
) -> Option<&'a ExtraMenuItem> {
    items.iter().find(|item| security_key(&item.text) == page)
}

/// The framed entry point: the deep link from the splat, or the menu item's href.
///
/// The splat is the frame's full pathname, base path included (`useIframeSync`), so it is not
/// prefixed again. It comes from the address bar, so it is re-encoded like a plugin deep link and
/// falls back to `href` when a browser would read it as another host (`sameOriginPath`).
pub(super) fn initial_src(rest: &[String], href: &str) -> String {
    let params = PluginParams {
        splat: rest.to_vec(),
        ..Default::default()
    };
    deep_link(&params).unwrap_or_else(|| href.to_string())
}

#[component]
pub(crate) fn SecurityPage(page: String, rest: Vec<String>) -> Element {
    let shell = use_shell();
    let config = crate::data::config::use_config()?;
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());
    let title = format!("{} - {instance_name}", shell.t("common", "nav.security"));

    let items = shell.data.read().extra_menu_items.clone();
    let target = security_target(&items, &page).cloned();
    let entry = Some(initial_src(&rest, "")).filter(|path| !path.is_empty());

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: SECURITY_CSS }
        if let Some(target) = target {
            SecurityFrame {
                base_path: format!("/security/{page}"),
                src: initial_src(&rest, &airflow_ui_api::with_base(&target.href)),
                deep_link: entry,
                title: target.text.clone(),
            }
        } else {
            ErrorPage {}
        }
    }
}

/// `SecurityIframe`: the framed page and the two-way address-bar sync.
#[component]
fn SecurityFrame(
    base_path: String,
    src: String,
    /// The path the address bar already carries, when the route arrived with one.
    #[props(default)] deep_link: Option<String>,
    title: String,
) -> Element {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        let navigator = use_navigator();
        let base = base_path.clone();
        let entry = deep_link.clone();
        let started = use_hook(|| std::rc::Rc::new(std::cell::Cell::new(false)));
        // The sync needs the mounted element; the iframe's `src` is already the entry point, so
        // the first effect only wires the listener and reconciles a frame that already loaded.
        use_effect(move || {
            if started.replace(true) {
                return;
            }
            spawn_frame_sync(base.clone(), entry.clone(), navigator);
        });
    }
    let _ = (&base_path, &deep_link);

    rsx! {
        div { class: "settings-security-embed",
            iframe {
                class: "settings-security-frame",
                "sandbox": "allow-scripts allow-same-origin allow-forms",
                src: src.clone(),
                title: title.clone(),
            }
        }
    }
}

/// Mirrors the framed page into the address bar, or sends the user home outside `/auth/`.
///
/// The reference reads `contentWindow.location` and calls `navigate(..., { replace: true })`. The
/// browser side runs in one `eval` listener (there is no `web-sys` iframe feature in this crate);
/// it sends the target path back and the router performs the same replace.
#[cfg(all(feature = "web", target_arch = "wasm32"))]
fn spawn_frame_sync(
    base_path: String,
    deep_link: Option<String>,
    navigator: dioxus::router::Navigator,
) {
    // JSON is valid JavaScript: a path becomes a quoted string and `None` becomes `null`.
    let base = serde_json::to_string(&base_path).unwrap_or_else(|_| "\"\"".to_string());
    let allowed =
        serde_json::to_string(&airflow_ui_api::with_base("/auth/")).unwrap_or_else(|_| "\"\"".to_string());
    let entry = serde_json::to_string(&deep_link).unwrap_or_else(|_| "null".to_string());
    let script = format!(
        r#"(function () {{
  const frame = document.querySelector('iframe.settings-security-frame');
  if (!frame || frame.dataset.settingsSecuritySynced === '1') return;
  frame.dataset.settingsSecuritySynced = '1';
  let synced = {entry};
  let redirecting = false;
  const reconcile = () => {{
    let href, pathname, search, hash;
    try {{
      ({{ href, pathname, search, hash }} = frame.contentWindow.location);
    }} catch (error) {{
      return;
    }}
    if (!href || href === 'about:blank') return;
    if (!pathname.startsWith({allowed})) {{
      if (redirecting) return;
      redirecting = true;
      frame.src = 'about:blank';
      dioxus.send('/');
      return;
    }}
    const key = pathname + search + hash;
    if (key === synced) return;
    synced = key;
    dioxus.send({base} + key);
  }};
  frame.addEventListener('load', reconcile);
  reconcile();
}})();"#
    );
    spawn(async move {
        let mut eval = dioxus::document::eval(&script);
        while let Ok(target) = eval.recv::<String>().await {
            navigator.replace(target);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn items() -> Vec<ExtraMenuItem> {
        vec![
            ExtraMenuItem {
                text: "Users".into(),
                href: "/auth/users/list/".into(),
            },
            ExtraMenuItem {
                text: "Audit Log".into(),
                href: "/auth/audit/log/".into(),
            },
        ]
    }

    #[test]
    fn the_page_key_lowercases_and_replaces_only_the_first_space() {
        assert_eq!(security_key("Users"), "users");
        assert_eq!(security_key("Audit Log"), "audit-log");
    }

    #[test]
    fn the_route_page_selects_the_menu_item() {
        assert_eq!(
            security_target(&items(), "users").map(|item| item.href.as_str()),
            Some("/auth/users/list/")
        );
        assert!(security_target(&items(), "roles").is_none());
    }

    #[test]
    fn the_splat_is_the_deep_link() {
        assert_eq!(initial_src(&[], "/auth/users/list/"), "/auth/users/list/");
        assert_eq!(
            initial_src(
                &["auth".into(), "users".into(), "edit".into(), "2".into()],
                "/auth/users/list/"
            ),
            "/auth/users/edit/2"
        );
    }

    #[test]
    fn the_splat_never_leaves_the_origin() {
        let href = "/auth/users/list/";
        for rest in [
            &["", "other.test"][..],
            &["/other.test"],
            &["\\other.test"],
            &["\t", "other.test"],
        ] {
            let rest: Vec<String> = rest.iter().map(|segment| segment.to_string()).collect();
            let src = initial_src(&rest, href);
            let browser_reads = src.replace(['\t', '\r', '\n'], "").replace('\\', "/");
            assert!(!browser_reads.starts_with("//"), "{rest:?} gave {src:?}");
        }
    }

    #[test]
    fn the_frame_renders_with_the_reference_sandbox() {
        let html = dioxus_ssr::render_element(rsx! {
            SecurityFrame {
                base_path: "/security/users".to_string(),
                src: "/auth/users/list/".to_string(),
                title: "Users".to_string(),
            }
        });
        assert!(html.contains(r#"class="settings-security-frame""#), "{html}");
        assert!(html.contains(r#"src="/auth/users/list/""#), "{html}");
        assert!(
            html.contains(r#"sandbox="allow-scripts allow-same-origin allow-forms""#),
            "{html}"
        );
    }
}
