//! Shell data and the pure menu/link builders ported from the 3.4.0 nav.
//!
//! Upstream reads `/ui/auth/menus`, `/ui/auth/me`, `/api/v2/version`, `/ui/plugins` and
//! `/ui/config` through the query cache (`layouts/Nav/Nav.tsx:126-146`,
//! `layouts/BaseLayout.tsx:36-44`). `data::server_fns::shell` provides the nav subset natively
//! (menus, extra security items, principal, swagger flag); the remaining fields are the
//! FND-04/FND-05 contract. [`ShellData::default`] authorizes every standard menu so tests and an
//! unauthenticated render keep the admin shape.
//!
//! Every label is translated with `airflow-ui-i18n`; the link tables copy the upstream arrays in
//! `BrowseButton.tsx:49-87`, `AdminButton.tsx:49-80`, `DocsButton.tsx:34-50`,
//! `SecurityButton.tsx:38-70` and `PluginMenus.tsx:28-88`.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use airflow_ui_i18n::I18n;

use crate::shell::preferences::ThemePreference;

/// Every value of the upstream `MenuItem` enum, in the API's declaration order.
pub const MENU_ITEMS: &[&str] = &[
    "Required Actions",
    "Assets",
    "Audit Log",
    "Config",
    "Connections",
    "Dags",
    "Dag Bundles",
    "Deadlines",
    "Docs",
    "Jobs",
    "Plugins",
    "Pools",
    "Providers",
    "Variables",
    "XComs",
];

/// One entry of `authLinks.extra_menu_items` (`ExtraMenuItem` in `types.gen.ts`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtraMenuItem {
    pub text: String,
    pub href: String,
}

/// `currentUser` from `GET /ui/auth/me`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CurrentUser {
    /// The FAB account id, or the Simple username.
    pub id: String,
    pub username: String,
    /// `get_display_name() or get_name()`, as `/ui/auth/me` returns it.
    #[serde(default)]
    pub display_name: String,
    /// Absent for deployments without a team-aware auth manager.
    pub teams: Option<Vec<String>>,
}

/// A plugin-contributed nav item: an `ExternalViewResponse` or a `ReactAppResponse`.
///
/// `href` is present for external views; internal plugin apps route through `url_route`.
/// Source: `openapi-gen/requests/types.gen.ts:1622-1633` and `:2076-2087`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NavItem {
    pub name: String,
    pub href: Option<String>,
    pub url_route: Option<String>,
    pub icon: Option<String>,
    pub icon_dark_mode: Option<String>,
    pub category: Option<String>,
    pub nav_top_level: bool,
}

impl NavItem {
    /// External views open their `href`; react apps stay inside the UI.
    pub fn is_external(&self) -> bool {
        self.url_route.is_none()
    }

    /// The in-app destination for a plugin app.
    pub fn route(&self) -> Option<String> {
        self.url_route
            .as_ref()
            .map(|route| format!("/plugin/{route}"))
    }

    /// The icon URL for the resolved color mode, like `PluginMenuItem.tsx:48-52`.
    pub fn icon_for(&self, dark: bool) -> Option<&str> {
        match dark {
            true => self.icon_dark_mode.as_deref().or(self.icon.as_deref()),
            false => self.icon.as_deref(),
        }
    }
}

/// Everything the shell renders before pages load their own queries.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ShellData {
    /// `/api/v2/version.version`, shown under Docs (`DocsButton.tsx:66-87`).
    pub version: Option<String>,
    /// `/ui/auth/menus.authorized_menu_items`.
    pub authorized_menu_items: Vec<String>,
    /// `/ui/auth/menus.extra_menu_items`, the security menu.
    pub extra_menu_items: Vec<ExtraMenuItem>,
    /// `/ui/auth/me`.
    pub current_user: Option<CurrentUser>,
    /// `external_views` plus `react_apps` with destination `nav`, already filtered by FND-04.
    pub nav_items: Vec<NavItem>,
    /// `appbuilder_views` with a visible name add the legacy views link (`Nav.tsx:139-162`).
    pub has_legacy_views: bool,
    /// `/ui/config.enable_swagger_ui` (`DocsButton.tsx:61`).
    pub enable_swagger_ui: bool,
    /// `/ui/config.theme.icon` and `theme.icon_dark_mode` (`BaseLayout.tsx:36-44`).
    pub logo_light: Option<String>,
    pub logo_dark: Option<String>,
    /// Plugin-contributed locales listed by `/static/i18n/languages.json`
    /// (`LanguageSelector.tsx:33-46`).
    pub extra_languages: Vec<String>,
    /// Fixture clock (ADR-122); `None` uses the wall clock. Client-side payloads carry no clock.
    #[serde(skip)]
    pub clock: Option<DateTime<Utc>>,
}

impl Default for ShellData {
    fn default() -> Self {
        Self {
            version: None,
            authorized_menu_items: MENU_ITEMS.iter().map(|item| (*item).to_string()).collect(),
            extra_menu_items: Vec::new(),
            current_user: None,
            nav_items: Vec::new(),
            has_legacy_views: false,
            enable_swagger_ui: false,
            logo_light: None,
            logo_dark: None,
            extra_languages: Vec::new(),
            clock: None,
        }
    }
}

impl ShellData {
    /// Whether `/ui/auth/menus` granted one of the `MenuItem` strings.
    pub fn authorized(&self, item: &str) -> bool {
        self.authorized_menu_items
            .iter()
            .any(|granted| granted == item)
    }

    /// The `theme.tokens`-style custom logo is configured.
    pub fn has_custom_logo(&self) -> bool {
        self.logo_light.is_some() || self.logo_dark.is_some()
    }

    /// The clock to render; the fixture mode pins it (ADR-122).
    pub fn now(&self) -> DateTime<Utc> {
        self.clock.unwrap_or_else(Utc::now)
    }
}

/// A plain nav destination with its already-translated label.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NavLink {
    pub href: String,
    pub label: String,
    pub external: bool,
}

impl NavLink {
    fn internal(href: &str, label: String) -> Self {
        Self {
            href: href.to_string(),
            label,
            external: false,
        }
    }

    fn external(href: String, label: String) -> Self {
        Self {
            href,
            label,
            external: true,
        }
    }
}

/// `BrowseButton.tsx:49-87`: the array order is the menu order.
pub fn browse_links(authorized: &[String], i18n: &I18n) -> Vec<NavLink> {
    let entries = [
        ("/events", "Audit Log", "browse.auditLog"),
        ("/dag_bundles", "Dag Bundles", "browse.dagBundles"),
        ("/dag_runs", "Dags", "dagRun_other"),
        ("/deadlines", "Deadlines", "browse.deadlines"),
        ("/jobs", "Jobs", "browse.jobs"),
        ("/task_instances", "Dags", "taskInstance_other"),
        ("/xcoms", "XComs", "browse.xcoms"),
        (
            "/required_actions",
            "Required Actions",
            "browse.requiredActions",
        ),
    ];
    entries
        .iter()
        .filter(|(_, title, _)| authorized.iter().any(|granted| granted == title))
        .map(|(href, _, key)| NavLink::internal(href, i18n.t("common", key, &Default::default())))
        .collect()
}

/// `AdminButton.tsx:49-80`.
pub fn admin_links(authorized: &[String], i18n: &I18n) -> Vec<NavLink> {
    [
        ("/variables", "Variables"),
        ("/pools", "Pools"),
        ("/providers", "Providers"),
        ("/plugins", "Plugins"),
        ("/connections", "Connections"),
        ("/configs", "Config"),
    ]
    .iter()
    .filter(|(_, title)| authorized.iter().any(|granted| granted == title))
    .map(|(href, title)| {
        NavLink::internal(
            href,
            i18n.t("common", &format!("admin.{title}"), &Default::default()),
        )
    })
    .collect()
}

/// One entry of the security menu, with its translated label.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SecurityItem {
    pub text: String,
    pub key: String,
    pub href: String,
    pub label: String,
}

/// `SecurityButton.tsx:38-70`: the key is the lowercased text with the first space replaced.
///
/// Upstream builds a relative `security/<key>` path, which breaks outside the root route; this
/// port keeps the root-absolute `/security/<key>` the frozen route table expects.
pub fn security_items(extra: &[ExtraMenuItem], i18n: &I18n) -> Vec<SecurityItem> {
    extra
        .iter()
        .map(|item| {
            let key = item.text.to_lowercase().replacen(' ', "-", 1);
            // Only the five items FAB sends have a `security.*` key; a custom auth manager's item
            // falls back to its own text like `translate(key, { defaultValue: text })`.
            let translation_key = format!("security.{key}");
            let translated = i18n.t("common", &translation_key, &Default::default());
            let label = if translated == translation_key {
                item.text.clone()
            } else {
                translated
            };
            SecurityItem {
                text: item.text.clone(),
                href: format!("/security/{key}"),
                label,
                key,
            }
        })
        .collect()
}

/// `DocsButton.tsx:34-87`, in the upstream order.
pub fn docs_links(
    enable_swagger_ui: bool,
    show_api: bool,
    version: Option<&str>,
    i18n: &I18n,
) -> Vec<NavLink> {
    let mut links = vec![
        NavLink::external(
            "https://airflow.apache.org/docs/".to_string(),
            i18n.t("common", "docs.documentation", &Default::default()),
        ),
        NavLink::external(
            "https://github.com/apache/airflow".to_string(),
            i18n.t("common", "docs.githubRepo", &Default::default()),
        ),
    ];
    if enable_swagger_ui && show_api {
        links.push(NavLink::external(
            "/docs".to_string(),
            i18n.t("common", "docs.restApiReference", &Default::default()),
        ));
    }
    if let Some(version) = version {
        links.push(NavLink::external(
            format!("https://airflow.apache.org/docs/apache-airflow/{version}/index.html"),
            version.to_string(),
        ));
    }
    links
}

/// `existingCategories` (`Nav.tsx:51`): categories with their own nav button.
pub const EXISTING_CATEGORIES: &[&str] = &["user", "docs", "admin", "browse"];

/// The lowercased category, as `categorizeNavItems` compares it.
pub fn item_category(item: &NavItem) -> Option<String> {
    item.category.as_deref().map(str::to_lowercase)
}

/// `Nav.tsx:103-107`: every external view and react app whose destination is `nav`, per plugin
/// in list order, external views first.
pub fn plugin_nav_items(plugins: &[crate::plugins::PluginResponse]) -> Vec<NavItem> {
    let mut items = Vec::new();
    for plugin in plugins {
        items.extend(
            plugin
                .external_views
                .iter()
                .filter(|view| view.destination_str() == Some("nav"))
                .map(|view| NavItem {
                    name: view.name.clone(),
                    href: Some(view.href.clone()),
                    url_route: view.url_route.clone(),
                    icon: view.icon.clone(),
                    icon_dark_mode: view.icon_dark_mode.clone(),
                    category: view.category.clone(),
                    nav_top_level: view.nav_top_level.unwrap_or(false),
                }),
        );
        items.extend(
            plugin
                .react_apps
                .iter()
                .filter(|app| app.destination_str() == Some("nav"))
                .map(|app| NavItem {
                    name: app.name.clone(),
                    href: None,
                    url_route: app.url_route.clone(),
                    icon: app.icon.clone(),
                    icon_dark_mode: app.icon_dark_mode.clone(),
                    category: app.category.clone(),
                    nav_top_level: app.nav_top_level.unwrap_or(false),
                }),
        );
    }
    items
}

/// How `PluginMenus.tsx:28-88` splits plugin nav items.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PluginGroups {
    /// `nav_top_level` items rendered in the sidebar.
    pub promoted: Vec<NavItem>,
    /// Items rendered directly when there is no submenu.
    pub direct: Vec<NavItem>,
    /// Whether the remaining items get a Plugins menu.
    pub show_menu: bool,
    /// Uncategorised items inside the Plugins menu, in arrival order.
    pub menu_items: Vec<NavItem>,
    /// Categorised items inside the Plugins menu, in first-seen category order.
    pub categories: Vec<(String, Vec<NavItem>)>,
}

/// Builds the plugin groups with the upstream rule: a submenu needs two or more remaining items,
/// otherwise a single remaining item is promoted to the toolbar.
pub fn group_plugin_items(items: &[NavItem]) -> PluginGroups {
    let promoted: Vec<NavItem> = items
        .iter()
        .filter(|item| item.nav_top_level)
        .cloned()
        .collect();
    let remaining: Vec<NavItem> = items
        .iter()
        .filter(|item| !item.nav_top_level)
        .cloned()
        .collect();
    let show_menu = remaining.len() >= 2;

    if !show_menu {
        return PluginGroups {
            promoted,
            direct: remaining,
            show_menu: false,
            menu_items: Vec::new(),
            categories: Vec::new(),
        };
    }

    let mut menu_items = Vec::new();
    let mut categories: Vec<(String, Vec<NavItem>)> = Vec::new();
    for item in remaining {
        match item.category.clone() {
            Some(category) => match categories.iter_mut().find(|(name, _)| *name == category) {
                Some((_, group)) => group.push(item),
                None => categories.push((category, vec![item])),
            },
            None => menu_items.push(item),
        }
    }

    PluginGroups {
        promoted,
        direct: Vec::new(),
        show_menu,
        menu_items,
        categories,
    }
}

/// The active-path rule of `NavButton.tsx:51-52`: a target matches its exact path, or a path with
/// the target as a whole segment prefix. `/` only matches `/`.
pub fn is_active(target: &str, path: &str) -> bool {
    let target = target.trim_end_matches('/');
    let path = path
        .split(['?', '#'])
        .next()
        .unwrap_or(path)
        .trim_end_matches('/');
    if target.is_empty() || target == "/" {
        return path.is_empty() || path == "/";
    }
    path == target
        || path
            .strip_prefix(target)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// The theme options in the user menu (`UserSettingsButton.tsx:55-75`).
pub const THEME_OPTIONS: &[(ThemePreference, &str)] = &[
    (ThemePreference::Light, "appearance.lightMode"),
    (ThemePreference::Dark, "appearance.darkMode"),
    (ThemePreference::System, "appearance.systemMode"),
];

/// Teams beyond the five the menu shows before a tooltip (`UserSettingsButton.tsx:39`).
pub const MAX_VISIBLE_TEAMS: usize = 5;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plugin_nav_items_keep_only_the_nav_destination_in_upstream_order() {
        use crate::plugins::{
            ExternalView, ExternalViewDestination, PluginResponse, ReactApp, ReactAppDestination,
        };
        let plugins = vec![PluginResponse {
            name: "fixture".into(),
            react_apps: vec![
                ReactApp {
                    name: "App".into(),
                    url_route: Some("app".into()),
                    destination: Some(ReactAppDestination::Nav),
                    ..Default::default()
                },
                ReactApp {
                    name: "Board".into(),
                    destination: Some(ReactAppDestination::Dashboard),
                    ..Default::default()
                },
            ],
            external_views: vec![ExternalView {
                name: "Docs site".into(),
                href: "https://example.com".into(),
                category: Some("Browse".into()),
                nav_top_level: Some(true),
                destination: Some(ExternalViewDestination::Nav),
                ..Default::default()
            }],
            ..Default::default()
        }];
        let items = plugin_nav_items(&plugins);
        let names: Vec<&str> = items.iter().map(|item| item.name.as_str()).collect();
        assert_eq!(names, ["Docs site", "App"]);
        assert_eq!(items[0].href.as_deref(), Some("https://example.com"));
        assert!(items[0].nav_top_level);
        assert_eq!(item_category(&items[0]).as_deref(), Some("browse"));
        assert_eq!(items[1].route().as_deref(), Some("/plugin/app"));
        assert!(items[1].href.is_none());
    }

    fn i18n() -> I18n {
        I18n::new("en")
    }

    #[test]
    fn defaults_authorize_every_standard_item() {
        let data = ShellData::default();
        for item in MENU_ITEMS {
            assert!(data.authorized(item), "{item}");
        }
        assert!(!data.has_custom_logo());
        assert_eq!(data.authorized_menu_items.len(), 15);
    }

    #[test]
    fn browse_links_follow_authorization_and_alphabetical_order() {
        let links = browse_links(
            &["Dags".to_string(), "Jobs".to_string(), "XComs".to_string()],
            &i18n(),
        );
        let hrefs: Vec<&str> = links.iter().map(|link| link.href.as_str()).collect();
        assert_eq!(hrefs, ["/dag_runs", "/jobs", "/task_instances", "/xcoms"]);
        assert_eq!(links[0].label, "Dag Runs");
        assert_eq!(links[2].label, "Task Instances");

        let only_pools = browse_links(&["Pools".to_string()], &i18n());
        assert!(only_pools.is_empty());
    }

    #[test]
    fn admin_links_follow_authorization() {
        let links = admin_links(
            &[
                "Variables".to_string(),
                "Pools".to_string(),
                "Providers".to_string(),
                "Plugins".to_string(),
                "Connections".to_string(),
                "Config".to_string(),
            ],
            &i18n(),
        );
        let hrefs: Vec<&str> = links.iter().map(|link| link.href.as_str()).collect();
        assert_eq!(
            hrefs,
            [
                "/variables",
                "/pools",
                "/providers",
                "/plugins",
                "/connections",
                "/configs"
            ]
        );
        assert_eq!(links[5].label, "Config");
    }

    #[test]
    fn security_items_derive_the_key_and_link() {
        let items = security_items(
            &[
                ExtraMenuItem {
                    text: "Users".to_string(),
                    href: "/security/users".to_string(),
                },
                ExtraMenuItem {
                    text: "Audit Log".to_string(),
                    href: "/security/audit-log".to_string(),
                },
            ],
            &i18n(),
        );
        assert_eq!(items[0].key, "users");
        assert_eq!(items[0].href, "/security/users");
        assert_eq!(items[0].label, "Users");
        assert_eq!(items[1].key, "audit-log");
        // Upstream has no `security.audit-log` key, so the defaultValue carries the item's text.
        assert_eq!(items[1].label, "Audit Log");

        let translated = security_items(
            &[ExtraMenuItem {
                text: "Users".to_string(),
                href: "/auth/users/list/".to_string(),
            }],
            &I18n::new("de"),
        );
        assert_eq!(translated[0].label, "Benutzer");
    }

    #[test]
    fn docs_links_drop_the_api_reference_without_config_and_permission() {
        let links = docs_links(false, true, None, &i18n());
        assert_eq!(links.len(), 2);
        assert_eq!(links[0].href, "https://airflow.apache.org/docs/");

        let links = docs_links(true, true, Some("3.4.1"), &i18n());
        assert_eq!(links.len(), 4);
        assert_eq!(links[2].href, "/docs");
        assert_eq!(links[3].label, "3.4.1");
        assert_eq!(
            links[3].href,
            "https://airflow.apache.org/docs/apache-airflow/3.4.1/index.html"
        );

        assert_eq!(docs_links(true, false, None, &i18n()).len(), 2);
    }

    #[test]
    fn plugin_groups_promote_a_single_remaining_item() {
        let single = group_plugin_items(&[NavItem {
            name: "Review".to_string(),
            url_route: Some("review".to_string()),
            ..Default::default()
        }]);
        assert!(!single.show_menu);
        assert_eq!(single.direct.len(), 1);

        let groups = group_plugin_items(&[
            NavItem {
                name: "Promoted".to_string(),
                nav_top_level: true,
                ..Default::default()
            },
            NavItem {
                name: "Review".to_string(),
                category: Some("Quality".to_string()),
                ..Default::default()
            },
            NavItem {
                name: "Other review".to_string(),
                category: Some("Quality".to_string()),
                ..Default::default()
            },
            NavItem {
                name: "Plain".to_string(),
                ..Default::default()
            },
        ]);
        assert_eq!(groups.promoted.len(), 1);
        assert!(groups.show_menu);
        assert_eq!(groups.menu_items.len(), 1);
        assert_eq!(groups.categories.len(), 1);
        assert_eq!(groups.categories[0].0, "Quality");
        assert_eq!(groups.categories[0].1.len(), 2);
    }

    #[test]
    fn active_paths_match_matchpath_semantics() {
        assert!(is_active("/home", "/home"));
        assert!(!is_active("/home", "/"));
        assert!(is_active("/dags", "/dags"));
        assert!(is_active("/dags", "/dags/canary"));
        assert!(is_active("/dags", "/dags/canary/runs/manual__1"));
        assert!(!is_active("/dags", "/dag_runs"));
        assert!(!is_active("/dags", "/dagsx"));
        assert!(is_active("/", "/"));
        assert!(!is_active("/", "/home"));
        assert!(is_active("/pools", "/pools/"));
        assert!(is_active("/pools", "/pools?page=2"));
    }

    #[test]
    fn custom_logo_flags_and_now_use_the_fixture_clock() {
        let mut data = ShellData::default();
        assert!(!data.has_custom_logo());
        data.logo_dark = Some("/static/logo-dark.svg".to_string());
        assert!(data.has_custom_logo());

        let fixed = chrono::DateTime::parse_from_rfc3339("2026-01-15T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        data.clock = Some(fixed);
        assert_eq!(data.now(), fixed);
    }
}
