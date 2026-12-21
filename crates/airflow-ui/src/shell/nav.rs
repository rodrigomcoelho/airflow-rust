//! The sidebar nav, its menus and the user menu.
//!
//! Ports `layouts/Nav/Nav.tsx` plus `NavButton.tsx`, `DagsButton.tsx`, `BrowseButton.tsx`,
//! `AdminButton.tsx`, `SecurityButton.tsx`, `DocsButton.tsx`, `PluginMenus.tsx`,
//! `PluginMenuItem.tsx` and `UserSettingsButton.tsx`.
//!
//! The nav is fixed on the inline-start edge (logical `inset-inline-start`, so RTL mirrors it).
//! Destinations are plain `<a href>` on purpose: the dispatcher decides per URL whether the
//! Dioxus UI or the React fallback serves it (ADR-109), and a full load is the only handoff
//! between the two SPAs. The `Menus` open/close is local; Escape and a transparent backdrop close
//! them, matching the upstream dismissal behavior without portalling.

use chrono::{DateTime, Utc};
use dioxus::prelude::*;

use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{ToastKind, Tooltip};

use crate::data::{MutationOptions, QueryError, server_fns, use_mutation};
use crate::plugins::PluginCatalog;
use crate::shell::context::use_shell;
use crate::shell::icons::{
    airflow_pin, dag_icon, fi_book_open, fi_check, fi_chevron_left, fi_chevron_right, fi_clock,
    fi_database, fi_external_link, fi_eye, fi_globe, fi_grid, fi_key, fi_lock, fi_log_out,
    fi_monitor, fi_moon, fi_settings, fi_sun, fi_user, lu_plug,
};
use crate::shell::modals::{
    GeneratedToken, LanguageModal, LogoutModal, TimezoneModal, TokenGenerationModal, TokenKind,
};
use crate::shell::model::{
    EXISTING_CATEGORIES, MAX_VISIBLE_TEAMS, NavItem, NavLink, PluginGroups, SecurityItem,
    THEME_OPTIONS, admin_links, browse_links, docs_links, group_plugin_items, is_active,
    item_category, plugin_nav_items, security_items,
};
use crate::shell::preferences::{ColorMode, ThemePreference, timezone_offset, timezone_tooltip};
use crate::shell::use_toaster;

/// The sidebar. `current_path` is the matched route's path; a page rendered outside the router
/// (tests, future embedded shells) passes the path it is rendering.
#[component]
pub fn Nav(current_path: String) -> Element {
    let shell = use_shell();
    let i18n = shell.locale.read();
    let data = shell.data.read();
    let mut timezone_open = use_signal(|| false);

    let dags_authorized = data.authorized("Dags");
    let assets_authorized = data.authorized("Assets");
    let browse = browse_links(&data.authorized_menu_items, i18n.inner());
    let admin = admin_links(&data.authorized_menu_items, i18n.inner());
    let security = security_items(&data.extra_menu_items, i18n.inner());
    let docs = docs_links(
        data.enable_swagger_ui,
        data.authorized("Docs"),
        data.version.as_deref(),
        i18n.inner(),
    );

    // `Nav.tsx:103-140`: the plugin list arrives on the client, like upstream's query.
    let catalog = try_consume_context::<PluginCatalog>()
        .map(|catalog| catalog.plugins())
        .unwrap_or_default();
    let mut nav_items = data.nav_items.clone();
    nav_items.extend(plugin_nav_items(&catalog));
    let has_legacy_views = data.has_legacy_views
        || catalog
            .iter()
            .any(|plugin| plugin.has_named_appbuilder_view());
    let in_category = |category: &str| -> Vec<NavItem> {
        nav_items
            .iter()
            .filter(|item| item_category(item).as_deref() == Some(category))
            .cloned()
            .collect()
    };
    let browse_plugins = in_category("browse");
    let admin_plugins = in_category("admin");
    let docs_plugins = in_category("docs");
    let user_plugins = in_category("user");
    let mut plugin_items: Vec<NavItem> = nav_items
        .iter()
        .filter(|item| {
            !item_category(item)
                .is_some_and(|category| EXISTING_CATEGORIES.contains(&category.as_str()))
        })
        .cloned()
        .collect();
    if has_legacy_views {
        plugin_items.push(NavItem {
            name: shell.t("common", "nav.legacyFabViews"),
            href: Some("/pluginsv2".to_string()),
            url_route: Some("legacy-fab-views".to_string()),
            ..Default::default()
        });
    }
    let plugins = group_plugin_items(&plugin_items);

    let dark = shell.color_mode() == ColorMode::Dark;
    let timezone = shell.timezone();
    let now: DateTime<Utc> = data.now();
    let offset = timezone_offset(&timezone, now);
    let tooltip = timezone_tooltip(&timezone, now);
    let has_custom_logo = data.has_custom_logo();

    let browse_active = browse
        .iter()
        .any(|link| is_active(&link.href, &current_path));
    let admin_active = admin
        .iter()
        .any(|link| is_active(&link.href, &current_path));
    let security_active = security
        .iter()
        .any(|item| is_active(&item.href, &current_path));

    rsx! {
        div {
            class: "airflow-nav",
            "data-testid": "nav-sidebar",
            div { class: "airflow-nav-group",
                Logo {
                    title: shell.t("common", "nav.home"),
                    light: data.logo_light.clone(),
                    dark: data.logo_dark.clone(),
                    mode: shell.color_mode(),
                }
                NavButton {
                    test_id: "nav-dashboard-link",
                    label: shell.t("common", "nav.dashboard"),
                    href: Some("/home".to_string()),
                    active: is_active("/home", &current_path),
                    icon: fi_grid(20),
                }
                if dags_authorized {
                    NavButton {
                        test_id: "nav-dags-link",
                        label: shell.t("common", "nav.dags"),
                        href: Some(crate::shell::dags_search::remembered_dags_href()),
                        active: is_active("/dags", &current_path),
                        icon: dag_icon(20),
                    }
                } else {
                    NavButton {
                        test_id: "nav-dags-link",
                        label: shell.t("common", "nav.dags"),
                        disabled: true,
                        icon: dag_icon(20),
                    }
                }
                NavButton {
                    test_id: "nav-assets-link",
                    label: shell.t("common", "nav.assets"),
                    href: Some("/assets".to_string()),
                    active: is_active("/assets", &current_path),
                    disabled: !assets_authorized,
                    icon: fi_database(20),
                }
                if !browse.is_empty() || !browse_plugins.is_empty() {
                    NavMenu {
                        label: shell.t("common", "nav.browse"),
                        active: browse_active,
                        icon: fi_globe(20),
                        for link in browse {
                            NavMenuLink { link }
                        }
                        for item in browse_plugins {
                            PluginMenuEntry { item, dark }
                        }
                    }
                }
                if !admin.is_empty() || !admin_plugins.is_empty() {
                    NavMenu {
                        label: shell.t("common", "nav.admin"),
                        active: admin_active,
                        icon: fi_settings(20),
                        for link in admin {
                            NavMenuLink { link }
                        }
                        for item in admin_plugins {
                            PluginMenuEntry { item, dark }
                        }
                    }
                }
                if !security.is_empty() {
                    NavMenu {
                        label: shell.t("common", "nav.security"),
                        active: security_active,
                        icon: fi_lock(20),
                        for item in security {
                            SecurityMenuEntry { item }
                        }
                    }
                }
                PluginMenus {
                    groups: plugins,
                    dark,
                    current_path: current_path.clone(),
                }
            }
            div { class: "airflow-nav-group airflow-nav-group--bottom",
                NavMenu {
                    label: shell.t("common", "nav.docs"),
                    active: false,
                    icon: fi_book_open(20),
                    for link in docs {
                        NavMenuLink { link }
                    }
                    for item in docs_plugins {
                        PluginMenuEntry { item, dark }
                    }
                }
                Tooltip { content: rsx! { "{tooltip}" },
                    NavButton {
                        label: offset,
                        onclick: move |_| timezone_open.set(true),
                        icon: fi_clock(20),
                    }
                }
                UserMenu { plugins: user_plugins }
                if has_custom_logo {
                    a {
                        class: "airflow-nav-trademark",
                        href: "https://airflow.apache.org/",
                        target: "_blank",
                        rel: "noopener noreferrer",
                        "Apache Airflow®"
                    }
                }
            }
        }
        TimezoneModal {
            open: timezone_open(),
            on_close: move |_| timezone_open.set(false),
        }
    }
}

/// A Chakra `NavButton`: a 56 px square with a 20 px icon and a 10 px ellipsized label.
#[component]
pub fn NavButton(
    label: String,
    icon: Element,
    #[props(default)] href: Option<String>,
    #[props(default)] active: bool,
    #[props(default)] disabled: bool,
    #[props(default)] test_id: Option<String>,
    #[props(default)] onclick: Option<EventHandler<MouseEvent>>,
) -> Element {
    let class = nav_button_class(active);
    let mut attrs = Vec::new();
    if let Some(test_id) = test_id {
        attrs.push(Attribute::new("data-testid", test_id, None, false));
    }
    if active {
        attrs.push(Attribute::new("aria-current", "page", None, false));
    }
    if disabled {
        attrs.push(Attribute::new("aria-disabled", "true", None, false));
    }

    match href {
        Some(href) => rsx! {
            a {
                href: airflow_ui_api::with_base(&href),
                class,
                "aria-label": label,
                onclick: move |event| {
                    if let Some(handler) = onclick {
                        handler.call(event);
                    }
                },
                ..attrs,
                {icon}
                span { class: "airflow-nav-button-label", "{label}" }
            }
        },
        None => rsx! {
            button {
                r#type: "button",
                class,
                "aria-label": label,
                disabled,
                onclick: move |event| {
                    if let Some(handler) = onclick {
                        handler.call(event);
                    }
                },
                ..attrs,
                {icon}
                span { class: "airflow-nav-button-label", "{label}" }
            }
        },
    }
}

fn nav_button_class(active: bool) -> &'static str {
    if active {
        "airflow-nav-button airflow-nav-button--active"
    } else {
        "airflow-nav-button"
    }
}

/// The logo, or the `theme.icon` / `theme.icon_dark_mode` image when configured.
#[component]
fn Logo(
    title: String,
    #[props(default)] light: Option<String>,
    #[props(default)] dark: Option<String>,
    mode: ColorMode,
) -> Element {
    let mut failed = use_signal(|| false);
    let source = match mode {
        ColorMode::Dark => dark.or(light),
        ColorMode::Light => light,
    }
    .filter(|source| !source.is_empty());

    rsx! {
        a {
            class: "airflow-nav-logo",
            href: airflow_ui_api::with_base("/"),
            title,
            if let Some(source) = source.filter(|_| !failed()) {
                img {
                    class: "airflow-nav-logo-image",
                    src: source,
                    alt: "Logo",
                    onerror: move |_| failed.set(true),
                }
            } else {
                {airflow_pin(32)}
            }
        }
    }
}

/// Lets a menu item close the [`NavMenu`] that contains it (for actions that open a dialog).
#[derive(Clone, Copy)]
struct MenuController {
    open: Signal<bool>,
}

/// A hover/click menu in the sidebar. The trigger is a `NavButton`-styled `<button>`; the content
/// is rendered next to it and dismissed by Escape, the backdrop, or navigation.
#[component]
pub fn NavMenu(
    label: String,
    icon: Element,
    #[props(default)] active: bool,
    #[props(default)] test_id: Option<String>,
    children: Element,
) -> Element {
    let mut open = use_signal(|| false);
    use_context_provider(|| MenuController { open });
    let mut attrs = Vec::new();
    if let Some(test_id) = test_id {
        attrs.push(Attribute::new("data-testid", test_id, None, false));
    }
    if active {
        attrs.push(Attribute::new("aria-current", "page", None, false));
    }

    rsx! {
        div {
            class: "airflow-nav-menu",
            onpointerenter: move |event| {
                if event.pointer_type() == "mouse" {
                    open.set(true);
                }
            },
            onpointerleave: move |event| {
                if event.pointer_type() == "mouse" {
                    open.set(false);
                }
            },
            button {
                r#type: "button",
                class: nav_button_class(active),
                "aria-label": label,
                "aria-haspopup": "menu",
                "aria-expanded": if open() { "true" } else { "false" },
                onclick: move |_| open.toggle(),
                onkeydown: move |event| {
                    if event.key() == Key::Escape {
                        open.set(false);
                    }
                },
                ..attrs,
                {icon}
                span { class: "airflow-nav-button-label", "{label}" }
            }
            if open() {
                div {
                    class: "airflow-nav-menu-content",
                    role: "menu",
                    onkeydown: move |event| {
                        if event.key() == Key::Escape {
                            open.set(false);
                        }
                    },
                    {children}
                }
            }
        }
        if open() {
            div {
                class: "airflow-nav-menu-backdrop",
                onclick: move |_| open.set(false),
            }
        }
    }
}

/// One plain menu link. Role and href match the Chakra `Menu.Item asChild` markup.
#[component]
fn NavMenuLink(link: NavLink) -> Element {
    let mut attrs = Vec::new();
    if link.external {
        attrs.push(Attribute::new("target", "_blank", None, false));
        attrs.push(Attribute::new("rel", "noopener noreferrer", None, false));
    }
    rsx! {
        a {
            class: "airflow-nav-menu-item",
            role: "menuitem",
            href: airflow_ui_api::with_base(&link.href),
            ..attrs,
            span { class: "airflow-nav-menu-item-label", "{link.label}" }
            if link.external {
                span { class: "airflow-nav-menu-item-icon", {fi_external_link(16)} }
            }
        }
    }
}

/// One entry of the security menu.
#[component]
fn SecurityMenuEntry(item: SecurityItem) -> Element {
    rsx! {
        a {
            class: "airflow-nav-menu-item",
            role: "menuitem",
            href: airflow_ui_api::with_base(&item.href),
            "aria-label": item.label.clone(),
            span { class: "airflow-nav-menu-item-label", "{item.label}" }
        }
    }
}

/// A plugin external view or react app inside a menu.
#[component]
fn PluginMenuEntry(item: NavItem, dark: bool) -> Element {
    let icon = plugin_icon(&item, dark);
    let label = item.name.clone();
    match item.route() {
        Some(route) => rsx! {
            a {
                class: "airflow-nav-menu-item",
                role: "menuitem",
                href: airflow_ui_api::with_base(&route),
                "aria-label": label,
                {icon}
                span { class: "airflow-nav-menu-item-label", "{item.name}" }
            }
        },
        None => rsx! {
            a {
                class: "airflow-nav-menu-item",
                role: "menuitem",
                href: item.href.unwrap_or_default(),
                target: "_blank",
                rel: "noopener noreferrer",
                "aria-label": label,
                {icon}
                span { class: "airflow-nav-menu-item-label", "{item.name}" }
                span { class: "airflow-nav-menu-item-icon", {fi_external_link(16)} }
            }
        },
    }
}

fn plugin_icon(item: &NavItem, dark: bool) -> Element {
    match item.icon_for(dark) {
        Some(source) => rsx! {
            img { class: "airflow-nav-plugin-icon", src: source, alt: "" }
        },
        None => lu_plug(20),
    }
}

/// The Plugins toolbar entries and submenu (`PluginMenus.tsx`).
#[component]
fn PluginMenus(groups: PluginGroups, dark: bool, current_path: String) -> Element {
    let shell = use_shell();
    let label = shell.t("common", "nav.plugins");
    let menu_active = groups
        .menu_items
        .iter()
        .chain(groups.categories.iter().flat_map(|(_, items)| items))
        .filter_map(NavItem::route)
        .any(|route| is_active(&route, &current_path));

    rsx! {
        for item in groups.promoted {
            PluginTopLevel { item, dark, current_path: current_path.clone() }
        }
        if groups.show_menu {
            NavMenu { label, active: menu_active, icon: lu_plug(20),
                for item in groups.menu_items {
                    PluginMenuEntry { item, dark }
                }
                for (category, items) in groups.categories {
                    div { class: "airflow-nav-menu-group",
                        div { class: "airflow-nav-menu-group-label", "{category}" }
                        for item in items {
                            PluginMenuEntry { item, dark }
                        }
                    }
                }
            }
        } else {
            for item in groups.direct {
                PluginTopLevel { item, dark, current_path: current_path.clone() }
            }
        }
    }
}

#[component]
fn PluginTopLevel(item: NavItem, dark: bool, current_path: String) -> Element {
    let icon = plugin_icon(&item, dark);
    let active = item
        .route()
        .is_some_and(|route| is_active(&route, &current_path));
    match item.route() {
        Some(route) => rsx! {
            NavButton {
                label: item.name.clone(),
                href: Some(route),
                active,
                icon,
            }
        },
        None => rsx! {
            a {
                class: "airflow-nav-button",
                href: item.href.clone().unwrap_or_default(),
                target: "_blank",
                rel: "noopener noreferrer",
                "aria-label": item.name.clone(),
                {icon}
                span { class: "airflow-nav-button-label", "{item.name}" }
            }
        },
    }
}

/// The user menu: identity, settings, language, appearance, token, plugin entries, logout.
#[component]
fn UserMenu(#[props(default)] plugins: Vec<NavItem>) -> Element {
    let shell = use_shell();
    let mut language_open = use_signal(|| false);
    let mut logout_open = use_signal(|| false);
    let mut token_open = use_signal(|| false);
    let toaster = use_toaster();
    let error_title = shell.t("common", "tokenGeneration.errorTitle");
    let error_description = shell.t("common", "tokenGeneration.errorDescription");
    // `useAuthLinksServiceGenerateToken` (`TokenGenerationModal.tsx:55-68`) toasts failures.
    let token = use_mutation(
        |kind: TokenKind| async move {
            server_fns::generate_token(kind.as_str().to_string())
                .await
                .map_err(QueryError::from_server_fn)
        },
        MutationOptions {
            on_error: Some(EventHandler::new(move |error: QueryError| {
                let description = if error.message.is_empty() {
                    error_description.clone()
                } else {
                    error.message
                };
                toaster.push(ToastKind::Error, error_title.clone(), description);
            })),
            ..Default::default()
        },
    );
    let generated = token.data().map(|response| GeneratedToken {
        access_token: response.access_token,
        expires_in_seconds: Some(response.expires_in_seconds),
    });

    rsx! {
        NavMenu {
            label: shell.t("common", "user"),
            icon: fi_user(20),
            UserMenuPanel {
                plugins,
                on_language: move |_| language_open.set(true),
                on_token: move |_| token_open.set(true),
                on_logout: move |_| logout_open.set(true),
            }
        }
        LanguageModal {
            open: language_open(),
            on_close: move |_| language_open.set(false),
        }
        LogoutModal {
            open: logout_open(),
            on_close: move |_| logout_open.set(false),
        }
        TokenGenerationModal {
            open: token_open(),
            on_close: move |_| {
                token.reset();
                token_open.set(false);
            },
            on_generate: Some(EventHandler::new(move |kind| token.mutate().call(kind))),
            generated,
            pending: token.is_pending(),
        }
    }
}

#[component]
fn UserMenuPanel(
    #[props(default)] plugins: Vec<NavItem>,
    on_language: EventHandler<()>,
    on_token: EventHandler<()>,
    on_logout: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let data = shell.data.read();
    let theme = *shell.theme.read();
    let language_rtl = shell.direction() == airflow_ui_i18n::Direction::Rtl;
    let settings = shell.t("common", "settings.title");
    let select_language = shell.t("common", "selectLanguage");
    let appearance = shell.t("common", "appearance.appearance");
    let generate_token = shell.t("common", "generateToken");
    let logout_label = shell.t("common", "logout");
    let menu = try_consume_context::<MenuController>();
    let close_menu = move || {
        if let Some(mut menu) = menu {
            menu.open.set(false);
        }
    };
    let close_language = close_menu;
    let close_token = close_menu;
    let close_logout = close_menu;

    rsx! {
        if let Some(user) = data.current_user.clone() {
            div { class: "airflow-user-summary",
                p { class: "airflow-user-muted", {shell.t("common", "signedInAs")} }
                p { class: "airflow-user-name", "{user.display_name} (id: {user.id})" }
                if let Some(teams) = user.teams {
                    p { class: "airflow-user-muted airflow-user-teams-title",
                        {shell.t("common", "teams.title")}
                    }
                    if teams.is_empty() {
                        p { class: "airflow-user-muted", {shell.t("common", "teams.none")} }
                    } else {
                        div { class: "airflow-user-teams",
                            for team in teams.iter().take(MAX_VISIBLE_TEAMS) {
                                span { class: "airflow-user-team", "{team}" }
                            }
                            if teams.len() > MAX_VISIBLE_TEAMS {
                                TeamOverflow { teams: teams[MAX_VISIBLE_TEAMS..].to_vec() }
                            }
                        }
                    }
                }
            }
            div { class: "airflow-nav-menu-separator" }
        }
        a {
            class: "airflow-nav-menu-item",
            role: "menuitem",
            href: airflow_ui_api::with_base("/settings"),
            span { class: "airflow-nav-menu-item-icon", {fi_settings(16)} }
            span { class: "airflow-nav-menu-item-label", "{settings}" }
        }
        button {
            r#type: "button",
            class: "airflow-nav-menu-item",
            role: "menuitem",
            onclick: move |_| {
                close_language();
                on_language.call(());
            },
            span { class: "airflow-nav-menu-item-icon", {fi_globe(16)} }
            span { class: "airflow-nav-menu-item-label", "{select_language}" }
        }
        div { class: "airflow-nav-menu-group",
            div { class: "airflow-nav-menu-group-label",
                span { class: "airflow-nav-menu-item-icon", {fi_eye(16)} }
                span { "{appearance}" }
                span { class: "airflow-nav-menu-group-chevron",
                    if language_rtl { {fi_chevron_left(16)} } else { {fi_chevron_right(16)} }
                }
            }
            for &(preference, key) in THEME_OPTIONS {
                ThemeOption {
                    preference,
                    label: shell.t("common", key),
                    selected: theme == preference,
                }
            }
        }
        button {
            r#type: "button",
            class: "airflow-nav-menu-item",
            role: "menuitem",
            onclick: move |_| {
                close_token();
                on_token.call(());
            },
            span { class: "airflow-nav-menu-item-icon", {fi_key(16)} }
            span { class: "airflow-nav-menu-item-label", "{generate_token}" }
        }
        for item in plugins {
            PluginMenuEntry { item, dark: shell.color_mode() == ColorMode::Dark }
        }
        div { class: "airflow-nav-menu-separator" }
        button {
            r#type: "button",
            class: "airflow-nav-menu-item",
            role: "menuitem",
            onclick: move |_| {
                close_logout();
                on_logout.call(());
            },
            span {
                class: "airflow-nav-menu-item-icon",
                style: if language_rtl { "transform: rotate(180deg)" } else { "" },
                {fi_log_out(16)}
            }
            span { class: "airflow-nav-menu-item-label", "{logout_label}" }
        }
    }
}

#[component]
fn TeamOverflow(teams: Vec<String>) -> Element {
    let shell = use_shell();
    let label = shell.t_args(
        "common",
        "teams.more",
        &TranslateArgs::new().count(teams.len() as f64),
    );
    rsx! {
        Tooltip {
            content: rsx! {
                div { class: "airflow-teams-tooltip",
                    for team in teams {
                        div { "{team}" }
                    }
                }
            },
            span { class: "airflow-user-team airflow-user-team--more", "{label}" }
        }
    }
}

#[component]
fn ThemeOption(preference: ThemePreference, label: String, selected: bool) -> Element {
    let shell = use_shell();
    let icon = match preference {
        ThemePreference::Light => fi_sun(16),
        ThemePreference::Dark => fi_moon(16),
        ThemePreference::System => fi_monitor(16),
    };
    rsx! {
        button {
            r#type: "button",
            class: "airflow-nav-menu-item airflow-nav-menu-item--radio",
            role: "menuitemradio",
            "aria-checked": if selected { "true" } else { "false" },
            onclick: move |_| shell.set_theme(preference),
            span { class: "airflow-nav-menu-item-icon", {icon} }
            span { class: "airflow-nav-menu-item-label", "{label}" }
            if selected {
                span { class: "airflow-nav-menu-item-icon", {fi_check(16)} }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shell::context::provide_shell_with;
    use crate::shell::model::{CurrentUser, ShellData};
    use crate::shell::preferences::Bootstrap;

    #[test]
    fn security_menu_entry_names_the_link_by_its_translated_label() {
        let html = dioxus_ssr::render_element(rsx! {
            SecurityMenuEntry {
                item: SecurityItem {
                    text: "Users".into(),
                    key: "users".into(),
                    href: "/security/users".into(),
                    label: "Benutzer".into(),
                },
            }
        });
        assert!(html.contains(r#"aria-label="Benutzer""#), "{html}");
        assert!(!html.contains(r#"aria-label="Users""#), "{html}");
        assert!(html.contains(">Benutzer<"), "{html}");
    }

    #[test]
    fn nav_button_class_marks_active() {
        assert_eq!(
            nav_button_class(true),
            "airflow-nav-button airflow-nav-button--active"
        );
        assert_eq!(nav_button_class(false), "airflow-nav-button");
    }

    #[component]
    fn UserFixture(children: Element) -> Element {
        let data = ShellData {
            current_user: Some(CurrentUser {
                id: "7".into(),
                username: "airflow".to_string(),
                display_name: "Air Flow".to_string(),
                teams: Some(
                    (0..7)
                        .map(|index| format!("team-{index}"))
                        .collect::<Vec<_>>(),
                ),
            }),
            ..Default::default()
        };
        use_context_provider(crate::data::QueryClient::new);
        let _ = provide_shell_with(Bootstrap::default(), data);
        rsx! { {children} }
    }

    #[component]
    fn PanelFixture() -> Element {
        rsx! {
            UserMenuPanel {
                plugins: Vec::new(),
                on_language: move |_| {},
                on_token: move |_| {},
                on_logout: move |_| {},
            }
        }
    }

    #[test]
    fn user_menu_panel_shows_identity_teams_and_appearance() {
        let html = dioxus_ssr::render_element(rsx! {
            UserFixture {
                PanelFixture {}
            }
        });

        assert!(html.contains("Signed in as"), "{html}");
        assert!(html.contains("Air Flow (id: 7)"));
        assert!(html.contains("Teams"));
        for team in 0..5 {
            assert!(
                html.contains(&format!("team-{team}")),
                "missing team-{team}"
            );
        }
        assert!(
            !html.contains("team-5"),
            "the sixth team is in the tooltip only"
        );
        assert!(
            html.contains("and 2 more"),
            "the overflow count is translated"
        );
        assert!(html.contains("/settings"));
        assert!(html.contains("Select Language"));
        assert!(html.contains("Appearance"));
        assert!(html.contains("Light Mode"));
        assert!(html.contains("Dark Mode"));
        assert!(html.contains("Follow System Setting"));
        assert!(html.contains("Generate Token"));
        assert!(html.contains("Logout"));
        assert!(
            html.contains(r#"role="menuitemradio""#),
            "appearance options are radio items"
        );
        assert!(
            html.contains(r#"aria-checked="true""#),
            "system is selected"
        );
        assert!(html.contains(r#"role="menuitem""#));
    }
}
