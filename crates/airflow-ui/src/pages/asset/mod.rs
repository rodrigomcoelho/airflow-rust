//! RT-23: the asset detail family.
//!
//! Ports `pages/Asset/{Asset,AssetLayout,AssetGraph,AssetPanelButtons,Header,CreateAssetEvent}.tsx`
//! (Apache Airflow 3.4.0): the breadcrumb and create-event row, the split graph/panel layout, the
//! optional extra-data block, the header card and the three owned tabs — the asset events card
//! list, the partitions status table and the asset state store table. Plugin tabs come from the
//! shared catalog.
//!
//! `OWNED_ROUTES` names the three parameterized shapes exactly; `OWNED_PREFIXES` owns the plugin
//! subtree below the shell, which mounts the shared [`crate::pages::plugin::PluginView`] in the
//! same right panel, so a plugin tab keeps the asset header and graph.
//!
//! Data: `/ui/api/assets/detail`, `/ui/api/assets/asset-events`, `/ui/api/assets/partitions`,
//! `/ui/api/assets/state-store` and `/ui/api/assets/dependencies` (the native `/ui/dependencies`
//! port), all in-process through `airflow-api-core` (ADR-118). The mutation dialogs and the state
//! store writes live in `state_store_modal`.
//!
//! Stand-ins: the graph downloads as SVG instead of PNG (ADR-111); the state store value editor is
//! a textarea instead of Monaco.

pub(crate) mod events;
mod graph;
mod partitions;
mod query;
mod state_store;
mod state_store_modal;

use airflow_ui_api::dto::assets::AssetResponse;
use airflow_ui_i18n::TranslateArgs;
use airflow_ui_kit::{ApiError, Time, format_number};
use dioxus::document::Title;
use dioxus::prelude::*;

use crate::Route;
use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{QueryOptions, use_query};
use crate::data::server_fns::asset as asset_api;
use crate::pages::assets::CreateAssetEventModal;
use crate::plugins::applies_to::AppliesToContext;
use crate::plugins::catalog::PluginCatalog;
use crate::plugins::tabs::{PluginTab, plugin_tabs};
use crate::shell::{ColorMode, use_shell};

use events::AssetEventsTab;
use graph::AssetGraphPanel;
use partitions::AssetPartitionsTab;
use state_store::AssetStateStoreTab;

/// Shared with the task-instance Asset Events tab (RT-18), which renders the same card list.
pub(crate) const ASSET_CSS: &str = include_str!("asset.css");

/// The plugin tabs below the asset shell; the asset's own tabs stay exact routes.
pub(crate) const OWNED_PREFIXES: &[&str] = &["/assets/:asset_id/plugin"];
pub(crate) const OWNED_ROUTES: &[&str] = &[
    "/assets/:asset_id",
    "/assets/:asset_id/partitions",
    "/assets/:asset_id/asset-state-store",
];

pub(crate) fn page(route: &Route) -> Option<Element> {
    match route {
        Route::AssetEvents { asset_id } => Some(rsx! {
            AssetPage { asset_id: asset_id.clone(), tab: AssetTab::Events }
        }),
        Route::AssetPartitions { asset_id } => Some(rsx! {
            AssetPage { asset_id: asset_id.clone(), tab: AssetTab::Partitions }
        }),
        Route::AssetStateStore { asset_id } => Some(rsx! {
            AssetPage { asset_id: asset_id.clone(), tab: AssetTab::StateStore }
        }),
        Route::AssetPlugin {
            asset_id,
            page,
            rest,
        } => Some(rsx! {
            AssetPage {
                asset_id: asset_id.clone(),
                tab: AssetTab::Plugin,
                plugin_page: Some(page.clone()),
                plugin_rest: rest.clone(),
            }
        }),
        _ => None,
    }
}

/// Which tab of the asset family a route renders.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AssetTab {
    Events,
    Partitions,
    StateStore,
    /// A plugin tab below the asset shell; `AssetPage` builds its full URL from the route.
    Plugin,
}

impl AssetTab {
    /// The tab's path under the asset.
    pub(crate) fn path(self, asset_id: &str) -> String {
        match self {
            Self::Events => format!("/assets/{asset_id}"),
            Self::Partitions => format!("/assets/{asset_id}/partitions"),
            Self::StateStore => format!("/assets/{asset_id}/asset-state-store"),
            Self::Plugin => format!("/assets/{asset_id}/plugin"),
        }
    }
}

/// The full URL of a plugin tab, splat included; it is the path the plugin tab is active on.
fn plugin_path(asset_id: &str, page: &str, rest: &[String]) -> String {
    let mut path = format!("/assets/{asset_id}/plugin/{page}");
    for segment in rest {
        path.push('/');
        path.push_str(segment);
    }
    path
}

/// The asset detail page: breadcrumb, split graph/panel and the selected tab.
#[component]
pub(crate) fn AssetPage(
    asset_id: String,
    tab: AssetTab,
    #[props(default)] plugin_page: Option<String>,
    #[props(default)] plugin_rest: Vec<String>,
) -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());
    let multi_team = config.data.as_ref().is_some_and(|config| config.multi_team);

    let asset_query = use_query(
        asset_api::asset_key(&asset_id),
        {
            let asset_id = asset_id.clone();
            move || {
                let asset_id = asset_id.clone();
                async move {
                    let asset_id: i32 = asset_id.parse().unwrap_or(0);
                    asset_api::asset(asset_id)
                        .await
                        .map_err(QueryError::from_server_fn)
                }
            }
        },
        QueryOptions::default(),
    )?;
    let asset = asset_query.data.clone();
    let title = asset
        .as_ref()
        .map(|asset| format!("{} - {instance_name}", asset.name))
        .unwrap_or(instance_name);

    let path = match (tab, plugin_page.as_deref()) {
        (AssetTab::Plugin, Some(page)) => plugin_path(&asset_id, page, &plugin_rest),
        _ => tab.path(&asset_id),
    };
    let page_error = asset_query.error.as_ref().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message.clone(),
        detail: None,
    });

    // The split keeps one percentage in a signal; the separator drag and its arrow keys mirror
    // `react-resizable-panels`' 6% / 20% clamps.
    let mut left = use_signal(|| 70.0f64);
    let mut width = use_signal(|| 0.0f64);
    let mut dragging = use_signal(|| None::<f64>);
    let rtl = shell.direction() == airflow_ui_i18n::Direction::Rtl;
    let left_value = left();
    let main_style = format!("flex: {left_value} 1 0%;");
    let details_style = format!("flex: {} 1 0%;", 100.0 - left_value);
    let clamp = move |value: f64| value.clamp(6.0, 80.0);

    let plugins = plugin_tabs_for(&shell, asset.as_ref());
    let dark = shell.color_mode() == ColorMode::Dark;

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: ASSET_CSS }
        div { class: "asset-page",
                div { class: "asset-page__top",
                    nav {
                        class: "asset-crumb-row",
                        "data-testid": "asset-breadcrumb",
                        "aria-label": shell.t("common", "breadcrumb"),
                        div {
                            class: "asset-crumb-segment",
                            span { class: "asset-crumb-naming", "aria-current": "page",
                                span { class: "asset-crumb-caption", "{shell.t(\"common\", \"asset_one\")}" }
                                span { class: "asset-crumb-value-row",
                                    span { class: "asset-crumb-value",
                                        "{asset.as_ref().map(|asset| asset.name.clone()).unwrap_or_else(|| asset_id.clone())}"
                                    }
                                }
                            }
                        }
                    }
                    CreateAssetEventButton { asset: asset.clone() }
                }
                div {
                    class: "asset-progress",
                    style: if asset_query.is_loading() { "visibility:visible" } else { "visibility:hidden" },
                    div { class: "asset-progress__range" }
                }
                div {
                    class: "asset-split",
                    onmounted: move |event: Event<MountedData>| {
                        let mounted = event.data();
                        spawn(async move {
                            if let Ok(rect) = mounted.get_client_rect().await {
                                width.set(rect.size.width);
                            }
                        });
                    },
                    onpointermove: move |event: PointerEvent| {
                        let Some(last) = dragging() else {
                            return;
                        };
                        let current = event.client_coordinates().x;
                        let delta = (current - last) / width().max(1.0) * 100.0;
                        left.set(clamp(left() + if rtl { -delta } else { delta }));
                        dragging.set(Some(current));
                    },
                    onpointerup: move |_| dragging.set(None),
                    onpointerleave: move |_| dragging.set(None),
                    div {
                        class: "asset-split__main",
                        style: "{main_style}",
                        "data-testid": "asset-graph",
                        div { class: "asset-panel-content",
                            AssetGraphPanel {
                                asset_id: asset_id.clone(),
                                asset_name: asset.as_ref().map(|asset| asset.name.clone()),
                            }
                        }
                    }
                    div {
                        class: "asset-separator",
                        role: "separator",
                        "aria-orientation": "vertical",
                        "aria-valuemin": "6",
                        "aria-valuemax": "80",
                        "aria-valuenow": "{left_value}",
                        tabindex: "0",
                        onpointerdown: move |event: PointerEvent| {
                            event.prevent_default();
                            dragging.set(Some(event.client_coordinates().x));
                        },
                        onkeydown: move |event: KeyboardEvent| {
                            let step = match event.key() {
                                Key::ArrowLeft => Some(if rtl { 2.0 } else { -2.0 }),
                                Key::ArrowRight => Some(if rtl { -2.0 } else { 2.0 }),
                                Key::Home => Some(-100.0),
                                Key::End => Some(100.0),
                                _ => None,
                            };
                            if let Some(step) = step {
                                event.prevent_default();
                                left.set(clamp(left() + step));
                            }
                        },
                        div { class: "asset-separator__bar" }
                    }
                    div {
                        class: "asset-split__details",
                        style: "{details_style}",
                        "data-testid": "asset-details",
                        div { class: "asset-panel-content",
                        div { class: "asset-details",
                            if let Some(error) = page_error.clone() {
                                airflow_ui_kit::ErrorAlert { error: Some(error) }
                            }
                            AssetHeaderCard { asset: asset.clone(), multi_team }
                            if let Some(extra) = asset.as_ref().and_then(|asset| asset.extra.clone())
                                && extra.as_object().is_some_and(|extra| !extra.is_empty())
                            {
                                div {
                                    p { class: "asset-additional-data__title", "{shell.t(\"assets\", \"additional_data\")}" }
                                    pre { class: "asset-additional-data__code",
                                        {serde_json::to_string_pretty(&extra).unwrap_or_default()}
                                    }
                                }
                            }
                            AssetTabStrip {
                                asset_id: asset_id.clone(),
                                current: tab,
                                current_path: path.clone(),
                                plugins,
                                dark,
                            }
                            {
                                match tab {
                                    AssetTab::Events => rsx! {
                                        AssetEventsTab { asset_id: asset_id.clone(), path: path.clone() }
                                    },
                                    AssetTab::Partitions => rsx! {
                                        AssetPartitionsTab { asset_id: asset_id.clone(), path: path.clone() }
                                    },
                                    AssetTab::StateStore => rsx! {
                                        AssetStateStoreTab { asset_id: asset_id.clone(), path: path.clone() }
                                    },
                                    AssetTab::Plugin => rsx! {
                                        crate::pages::plugin::PluginView {
                                            page: plugin_page.clone().unwrap_or_default(),
                                            rest: plugin_rest.clone(),
                                            params: crate::plugins::props::PluginParams {
                                                asset_id: Some(asset_id.clone()),
                                                ..Default::default()
                                            },
                                        }
                                    },
                                }
                            }
                        }
                        }
                    }
                }
            }
    }
}

/// `CreateAssetEvent.tsx` with `variant="outline" withText`: the dialog is the list page's.
#[component]
fn CreateAssetEventButton(#[props(default)] asset: Option<AssetResponse>) -> Element {
    let shell = use_shell();
    let mut open = use_signal(|| false);
    let label = shell.t("assets", "createEvent.button");
    let trigger_asset = asset.clone();
    let disabled = asset.is_none();
    rsx! {
        airflow_ui_kit::Button {
            variant: airflow_ui_kit::ButtonVariant::Outline,
            disabled,
            onclick: move |_| open.set(true),
            {play_icon()}
            "{label}"
        }
        if let Some(asset) = trigger_asset
            && open()
        {
            CreateAssetEventModal {
                asset,
                open: true,
                on_close: move |_| open.set(false),
            }
        }
    }
}

/// `components/HeaderCard.tsx` with the asset stats.
#[component]
fn AssetHeaderCard(#[props(default)] asset: Option<AssetResponse>, #[props(default)] multi_team: bool) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    let aliases = asset
        .as_ref()
        .map(|asset| asset.aliases.clone())
        .unwrap_or_default();
    let watchers = asset
        .as_ref()
        .map(|asset| asset.watchers.clone())
        .unwrap_or_default();
    let scheduled = asset
        .as_ref()
        .map(|asset| asset.scheduled_dags.clone())
        .unwrap_or_default();
    let producing = asset
        .as_ref()
        .map(|asset| asset.producing_tasks.clone())
        .unwrap_or_default();
    let consuming = asset
        .as_ref()
        .map(|asset| asset.consuming_tasks.clone())
        .unwrap_or_default();
    rsx! {
        section { class: "asset-header-card", "data-testid": "header-card",
            div { class: "asset-header-card__top",
                div { class: "asset-header-card__identity",
                    span { class: "asset-header-card__icon", aria_hidden: "true", {database_icon()} }
                    div {
                        div { class: "asset-header-card__type", "{shell.t(\"common\", \"asset_one\")}" }
                        h2 { class: "asset-header-card__title",
                            "{asset.as_ref().map(|asset| asset.name.clone()).unwrap_or_default()}"
                        }
                    }
                }
            }
            div { class: "asset-header-card__stats",
                Stat {
                    label: shell.t("assets", "group"),
                    value: rsx! { "{asset.as_ref().map(|asset| asset.group.clone()).unwrap_or_default()}" },
                }
                Stat {
                    label: shell.t("assets", "producingTasks"),
                    value: rsx! {
                        PopoverList {
                            items: producing.into_iter().map(Dependency::Task).collect::<Vec<_>>(),
                            kind: DependencyKind::Task,
                            multi_team,
                        }
                    },
                }
                Stat {
                    label: shell.t("assets", "consumingTasks"),
                    value: rsx! {
                        PopoverList {
                            items: consuming.into_iter().map(Dependency::Inlet).collect::<Vec<_>>(),
                            kind: DependencyKind::Task,
                            multi_team,
                        }
                    },
                }
                Stat {
                    label: shell.t("assets", "scheduledDags"),
                    value: rsx! {
                        PopoverList {
                            items: scheduled.into_iter().map(Dependency::Dag).collect::<Vec<_>>(),
                            kind: DependencyKind::Dag,
                            multi_team,
                        }
                    },
                }
                if !aliases.is_empty() {
                    Stat {
                        label: shell.t("assets", "aliases"),
                        value: rsx! { AliasesPopover { aliases } },
                    }
                }
                if !watchers.is_empty() {
                    Stat {
                        label: shell.t("assets", "watchers"),
                        value: rsx! { WatchersPopover { watchers, timezone: timezone.clone() } },
                    }
                }
            }
        }
    }
}

#[component]
fn Stat(label: String, value: Element) -> Element {
    rsx! {
        div { class: "asset-header-stat", "data-testid": "stat",
            div { class: "asset-header-stat__label", "{label}" }
            div { class: "asset-header-stat__value", {value} }
        }
    }
}

/// One dependency row: a scheduled Dag or a producing/consuming task.
#[derive(Clone, Debug, PartialEq)]
enum Dependency {
    Dag(airflow_ui_api::dto::assets::DagScheduleAssetReference),
    Task(airflow_ui_api::dto::assets::TaskOutletAssetReference),
    Inlet(airflow_ui_api::dto::assets::TaskInletAssetReference),
}

impl Dependency {
    fn key(&self) -> String {
        match self {
            Self::Dag(dag) => dag.dag_id.clone(),
            Self::Task(task) => format!("{}-{}", task.dag_id, task.task_id),
            Self::Inlet(task) => format!("{}-{}", task.dag_id, task.task_id),
        }
    }

    fn href(&self) -> String {
        match self {
            Self::Dag(dag) => format!("/dags/{}", dag.dag_id),
            Self::Task(task) => format!("/dags/{}/tasks/{}", task.dag_id, task.task_id),
            Self::Inlet(task) => format!("/dags/{}/tasks/{}", task.dag_id, task.task_id),
        }
    }

    fn label(&self) -> String {
        match self {
            Self::Dag(dag) => dag.dag_id.clone(),
            Self::Task(task) => format!("{}.{}", task.dag_id, task.task_id),
            Self::Inlet(task) => format!("{}.{}", task.dag_id, task.task_id),
        }
    }

    /// Only the Dag and outlet-task references carry a team; an inlet reference has no team.
    fn team_name(&self) -> Option<&str> {
        match self {
            Self::Dag(dag) => dag.team_name.as_deref(),
            Self::Task(task) => task.team_name.as_deref(),
            Self::Inlet(_) => None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DependencyKind {
    Dag,
    Task,
}

/// `DependencyPopover.tsx`: an outline button with the count and plural noun; the content is the
/// Dag or `Dag.task` links with the owning team in multi-team mode. The button is disabled
/// without dependencies, like upstream.
#[component]
fn PopoverList(
    items: Vec<Dependency>,
    kind: DependencyKind,
    #[props(default)] multi_team: bool,
) -> Element {
    let shell = use_shell();
    let noun_key = match kind {
        DependencyKind::Dag => "dag",
        DependencyKind::Task => "task",
    };
    let noun = shell.t_args(
        "common",
        noun_key,
        &TranslateArgs::new().count(items.len() as f64),
    );
    let label = format!("{} {noun}", format_number(items.len()));
    let disabled = items.is_empty();
    let rows: Vec<Element> = items
        .into_iter()
        .map(|item| {
            rsx! {
                PopoverRow {
                    key: "{item.key()}",
                    item,
                    multi_team,
                }
            }
        })
        .collect();
    let mut open = use_signal(|| false);
    rsx! {
        div { class: "asset-popover",
            button {
                r#type: "button",
                class: "airflow-button airflow-button--outline airflow-button--sm",
                disabled,
                aria_haspopup: "dialog",
                aria_expanded: open(),
                onclick: move |_| open.toggle(),
                "{label}"
            }
            if open() {
                div { class: "asset-popover-content", role: "dialog", aria_label: label.clone(),
                    {rows.into_iter()}
                }
            }
        }
    }
}

#[component]
fn PopoverRow(item: Dependency, #[props(default)] multi_team: bool) -> Element {
    rsx! {
        div { class: "asset-popover-row",
            a { href: airflow_ui_api::with_base(item.href()), "{item.label()}" }
            crate::pages::teams::TeamNameWithIcon {
                team_name: item.team_name().map(str::to_string),
                multi_team,
            }
        }
    }
}

/// `AliasesPopover` (`components/Assets/ListPopover.tsx`).
#[component]
fn AliasesPopover(aliases: Vec<airflow_ui_api::dto::assets::AssetAliasResponse>) -> Element {
    let shell = use_shell();
    let noun = shell.t_args(
        "assets",
        "alias",
        &TranslateArgs::new().count(aliases.len() as f64),
    );
    let label = format!("{} {noun}", format_number(aliases.len()));
    let mut open = use_signal(|| false);
    rsx! {
        div { class: "asset-popover",
            button {
                r#type: "button",
                class: "airflow-button airflow-button--outline airflow-button--sm",
                aria_haspopup: "dialog",
                aria_expanded: open(),
                onclick: move |_| open.toggle(),
                "{label}"
            }
            if open() {
                div { class: "asset-popover-content", role: "dialog", aria_label: label.clone(),
                    for alias in aliases {
                        p { key: "{alias.id}", class: "asset-popover-row", "{alias.name}" }
                    }
                }
            }
        }
    }
}

/// `WatchersPopover`: the watcher name plus its trigger's created date.
#[component]
fn WatchersPopover(
    watchers: Vec<airflow_ui_api::dto::assets::AssetWatcherResponse>,
    timezone: String,
) -> Element {
    let shell = use_shell();
    let noun = shell.t_args(
        "assets",
        "watcher",
        &TranslateArgs::new().count(watchers.len() as f64),
    );
    let label = format!("{} {noun}", format_number(watchers.len()));
    let mut open = use_signal(|| false);
    rsx! {
        div { class: "asset-popover",
            button {
                r#type: "button",
                class: "airflow-button airflow-button--outline airflow-button--sm",
                aria_haspopup: "dialog",
                aria_expanded: open(),
                onclick: move |_| open.toggle(),
                "{label}"
            }
            if open() {
                div { class: "asset-popover-content", role: "dialog", aria_label: label.clone(),
                    for watcher in watchers {
                        p { key: "{watcher.trigger_id}", class: "asset-popover-row",
                            "{watcher.name} "
                            Time { datetime: Some(watcher.created_date), timezone: timezone.clone() }
                        }
                    }
                }
            }
        }
    }
}

/// `NavTabs.tsx`: the three owned tabs plus the plugin tabs, with the reference icons.
#[component]
fn AssetTabStrip(
    asset_id: String,
    current: AssetTab,
    current_path: String,
    plugins: Vec<PluginTab>,
    dark: bool,
) -> Element {
    let shell = use_shell();
    let current_path = current_path.trim_end_matches('/').to_string();
    let events = AssetTab::Events;
    let partitions = AssetTab::Partitions;
    let store = AssetTab::StateStore;
    let mut container = use_signal(|| 0.0f64);
    let show_labels = container() > 600.0;
    let events_label = events.label(&shell);
    let partitions_label = partitions.label(&shell);
    let store_label = store.label(&shell);
    let tabs = [
        (
            current == events,
            events.path(&asset_id),
            events_label,
            TabIcon::Timeline,
        ),
        (
            current == partitions,
            partitions.path(&asset_id),
            partitions_label,
            TabIcon::ViewModule,
        ),
        (
            current == store,
            store.path(&asset_id),
            store_label,
            TabIcon::Storage,
        ),
    ];
    rsx! {
        div {
            class: "asset-tabs",
            onmounted: move |event: Event<MountedData>| {
                let mounted = event.data();
                spawn(async move {
                    if let Ok(rect) = mounted.get_client_rect().await {
                        container.set(rect.size.width);
                    }
                });
            },
            onresize: move |event: Event<ResizeData>| {
                if let Ok(size) = event.data().get_border_box_size() {
                    container.set(size.width);
                }
            },
            for (active, href, label, icon) in tabs {
                a {
                    key: "{href}",
                    class: if active { "asset-tab asset-tab--active" } else { "asset-tab" },
                    href: airflow_ui_api::with_base(&href),
                    title: label.clone(),
                    "aria-current": if active { "page" },
                    // Core tabs carry an icon for the narrow panel only, like `NavTabs.tsx`.
                    if !show_labels {
                        span { class: "asset-tab__icon", aria_hidden: "true", {tab_icon(icon)} }
                    }
                    if show_labels {
                        span { class: "asset-tab__label", "{label}" }
                    }
                }
            }
            for plugin in plugins {
                a {
                    key: "{plugin.route}",
                    class: if current_path == format!("/assets/{asset_id}/plugin/{}", plugin.route) {
                        "asset-tab asset-tab--active"
                    } else {
                        "asset-tab"
                    },
                    href: airflow_ui_api::with_base(format!("/assets/{asset_id}/plugin/{}", plugin.route)),
                    title: "{plugin.name}",
                    if !show_labels || plugin.show_icon_with_label {
                        span { class: "asset-tab__icon", aria_hidden: "true",
                            if let Some(icon) = plugin_icon(&plugin, dark) {
                                img { src: "{icon}", alt: "" }
                            } else {
                                {crate::plugins::icons::plug_icon()}
                            }
                        }
                    }
                    if show_labels {
                        span { class: "asset-tab__label", "{plugin.name}" }
                    }
                }
            }
        }
    }
}

impl AssetTab {
    fn label(self, shell: &crate::shell::ShellContext) -> String {
        match self {
            Self::Events => shell.t("assets", "events"),
            Self::Partitions => shell.t("common", "partition_other"),
            Self::StateStore => shell.t("assets", "assetStateStore.title"),
            Self::Plugin => shell.t("common", "nav.plugins"),
        }
    }
}

#[derive(Clone, Copy)]
enum TabIcon {
    Timeline,
    ViewModule,
    Storage,
}

fn tab_icon(icon: TabIcon) -> Element {
    let path = match icon {
        TabIcon::Timeline => "M23 8c0 1.1-.9 2-2 2a1.7 1.7 0 0 1-.51-.07l-3.56 3.55c.05.16.07.34.07.52 0 1.1-.9 2-2 2s-2-.9-2-2c0-.18.02-.36.07-.52l-2.55-2.55c-.16.05-.34.07-.52.07s-.36-.02-.52-.07l-4.55 4.56c.05.16.07.33.07.51 0 1.1-.9 2-2 2s-2-.9-2-2 .9-2 2-2c.18 0 .35.02.51.07l4.56-4.55C8.02 9.36 8 9.18 8 9c0-1.1.9-2 2-2s2 .9 2 2c0 .18-.02.36-.07.52l2.55 2.55c.16-.05.34-.07.52-.07s.36.02.52.07l3.55-3.56A1.7 1.7 0 0 1 19 8c0-1.1.9-2 2-2s2 .9 2 2",
        TabIcon::ViewModule => "M3 5v14h18V5zm16 6h-3.33V7H19zm-5.33 0h-3.33V7h3.33zM8.33 7v4H5V7zM5 17v-4h3.33v4zm5.33 0v-4h3.33v4zm5.34 0v-4H19v4z",
        TabIcon::Storage => "M2 20h20v-4H2zm2-3h2v2H4zM2 4v4h20V4zm4 3H4V5h2zm-4 7h20v-4H2zm2-3h2v2H4z",
    };
    rsx! {
        svg {
            view_box: "0 0 24 24",
            height: "1em",
            width: "1em",
            fill: "currentColor",
            stroke: "currentColor",
            stroke_width: "0",
            path { d: "{path}" }
        }
    }
}

fn plugin_icon(plugin: &PluginTab, dark: bool) -> Option<String> {
    if dark {
        plugin.icon_dark_mode.clone().or_else(|| plugin.icon.clone())
    } else {
        plugin.icon.clone()
    }
}

fn plugin_tabs_for(
    shell: &crate::shell::ShellContext,
    asset: Option<&AssetResponse>,
) -> Vec<PluginTab> {
    let plugins = try_consume_context::<PluginCatalog>()
        .map(|catalog| catalog.plugins())
        .unwrap_or_default();
    let context = AppliesToContext {
        asset: asset.and_then(|asset| serde_json::to_value(asset).ok()),
        ..AppliesToContext::default()
    };
    plugin_tabs(&plugins, "asset", &context, shell.color_mode() == ColorMode::Dark)
}

fn database_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "20",
            height: "20",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            ellipse { cx: "12", cy: "5", rx: "9", ry: "3" }
            path { d: "M3 5v14a9 3 0 0 0 18 0V5" }
            path { d: "M3 12a9 3 0 0 0 18 0" }
        }
    }
}

fn play_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "16",
            height: "16",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            polygon { points: "5 3 19 12 5 21 5 3" }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_owned_routes_are_the_three_tab_shapes() {
        assert_eq!(
            OWNED_ROUTES,
            [
                "/assets/:asset_id",
                "/assets/:asset_id/partitions",
                "/assets/:asset_id/asset-state-store"
            ]
        );
        assert_eq!(OWNED_PREFIXES, ["/assets/:asset_id/plugin"]);
        assert_eq!(AssetTab::Events.path("1"), "/assets/1");
        assert_eq!(AssetTab::Partitions.path("1"), "/assets/1/partitions");
        assert_eq!(AssetTab::StateStore.path("1"), "/assets/1/asset-state-store");
        assert_eq!(AssetTab::Plugin.path("1"), "/assets/1/plugin");
        assert_eq!(
            plugin_path("1", "review", &["deep".to_string()]),
            "/assets/1/plugin/review/deep"
        );
    }

    #[test]
    fn the_plugin_subtree_is_owned_below_the_asset_shell() {
        assert!(crate::route_ownership::owned("/assets/asset:1/plugin/review"));
        assert!(crate::route_ownership::owned(
            "/assets/asset:1/plugin/review/deep"
        ));
        assert_eq!(
            plugin_path("asset:1", "review", &["deep".to_string()]),
            "/assets/asset:1/plugin/review/deep"
        );
        assert!(!crate::route_ownership::owned("/assets/asset:1/plugins"));
    }

    #[test]
    fn the_dependency_links_follow_the_popover() {
        let dag = Dependency::Dag(airflow_ui_api::dto::assets::DagScheduleAssetReference {
            dag_id: "d".into(),
            created_at: String::new(),
            updated_at: String::new(),
            team_name: None,
        });
        assert_eq!(dag.href(), "/dags/d");
        let task = Dependency::Task(airflow_ui_api::dto::assets::TaskOutletAssetReference {
            dag_id: "d".into(),
            task_id: "t".into(),
            created_at: String::new(),
            updated_at: String::new(),
            team_name: None,
        });
        assert_eq!(task.href(), "/dags/d/tasks/t");
        assert_eq!(task.label(), "d.t");
    }

    use crate::shell::context::provide_shell_with;
    use crate::shell::model::ShellData;
    use crate::shell::preferences::Bootstrap;

    #[component]
    fn Fixture(children: Element) -> Element {
        let _ = provide_shell_with(Bootstrap::default(), ShellData::default());
        rsx! { {children} }
    }

    #[test]
    fn popover_rows_show_the_team_only_in_multi_team() {
        let task = Dependency::Task(airflow_ui_api::dto::assets::TaskOutletAssetReference {
            dag_id: "d".into(),
            task_id: "t".into(),
            created_at: String::new(),
            updated_at: String::new(),
            team_name: Some("team_a".into()),
        });
        let html = dioxus_ssr::render_element(rsx! {
            Fixture { PopoverRow { item: task.clone(), multi_team: true } }
        });
        assert!(html.contains("airflow-team-link"), "{html}");
        assert!(html.contains("href=\"/dags?teams=team_a\""), "{html}");
        assert!(html.contains("airflow-visually-hidden"), "{html}");
        let off = dioxus_ssr::render_element(rsx! {
            Fixture { PopoverRow { item: task, multi_team: false } }
        });
        assert!(!off.contains("airflow-team-link"), "{off}");
        assert!(!off.contains("airflow-icon"), "{off}");
        let inlet = Dependency::Inlet(airflow_ui_api::dto::assets::TaskInletAssetReference {
            dag_id: "d".into(),
            task_id: "t".into(),
            created_at: String::new(),
            updated_at: String::new(),
        });
        let html = dioxus_ssr::render_element(rsx! {
            Fixture { PopoverRow { item: inlet, multi_team: true } }
        });
        assert!(!html.contains("airflow-team-link"), "{html}");
    }
}

#[cfg(all(test, feature = "server"))]
mod server_tests {
    use crate::server::{is_server_fn, test_ssr::get};
    use dioxus::server::axum::http::{Method, StatusCode};

    #[tokio::test]
    async fn ssr_renders_the_asset_page_shell() {
        let (status, content_type, body) = get("/assets/920001").await;
        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("text/html"));
        assert!(body.contains(r#"class="asset-page""#), "{body}");
        assert!(
            body.contains(r#"data-testid="asset-breadcrumb""#),
            "{body}"
        );
        assert!(body.contains(r#"data-testid="header-card""#), "{body}");
        assert!(body.contains(r#"data-testid="asset-details""#), "{body}");
        assert!(body.contains("Asset State Store"), "{body}");
        assert!(body.contains("Partitions"), "{body}");
        assert!(body.contains("/assets/920001/partitions"), "{body}");
        assert!(body.contains("initial_dioxus_hydration_data"), "{body}");
        // Without a token every server function answers 401; the page still renders its shell.
        assert!(body.contains("401"), "{body}");
    }

    #[tokio::test]
    async fn ssr_renders_the_partitions_tab_shell() {
        let (status, _, body) = get("/assets/920001/partitions").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains(r#"class="asset-page""#), "{body}");
        assert!(body.contains(r#"data-testid="asset-details""#), "{body}");
        assert!(body.contains(r#"class="asset-partitions-tab""#), "{body}");
        assert!(
            body.contains(r#"data-testid="partition-status-materialized""#),
            "{body}"
        );
        assert!(body.contains("401"), "{body}");
    }

    #[tokio::test]
    async fn ssr_renders_the_state_store_tab_shell() {
        let (status, _, body) = get("/assets/920001/asset-state-store").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains(r#"data-testid="asset-details""#), "{body}");
        assert!(body.contains(r#"class="asset-store-tab""#), "{body}");
    }

    #[tokio::test]
    async fn ssr_renders_the_plugin_tab_shell() {
        let (status, content_type, body) = get("/assets/920001/plugin/no-such-plugin").await;
        assert_eq!(status, StatusCode::OK);
        assert!(content_type.starts_with("text/html"));
        assert!(body.contains(r#"class="asset-page""#), "{body}");
        assert!(body.contains(r#"data-testid="asset-details""#), "{body}");
        assert!(body.contains(r#"data-testid="asset-graph""#), "{body}");
        // The catalog loads after hydration, so SSR paints the plugin progress bar.
        assert!(body.contains("airflow-plugin-progress"), "{body}");
        assert!(body.contains("401"), "{body}");
    }

    #[test]
    fn the_asset_endpoints_are_registered() {
        assert!(is_server_fn(&Method::GET, "/ui/api/assets/detail"));
        assert!(is_server_fn(&Method::GET, "/ui/api/assets/asset-events"));
        assert!(is_server_fn(&Method::GET, "/ui/api/assets/partitions"));
        assert!(is_server_fn(&Method::GET, "/ui/api/assets/dependencies"));
        assert!(is_server_fn(&Method::GET, "/ui/api/assets/state-store"));
        assert!(is_server_fn(&Method::PUT, "/ui/api/assets/state-store"));
        assert!(is_server_fn(&Method::DELETE, "/ui/api/assets/state-store"));
    }
}
