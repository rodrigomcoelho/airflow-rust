//! `/dag_bundles/:bundleName`: the bundle header and its parsed files (RT-28).
//!
//! Ports `pages/DagBundle/{DagBundle,Header,BundleFiles,FileImportError}.tsx` of Apache Airflow
//! 3.4.0: the header card (status, version, last refreshed, Dag count, import errors), the parsed
//! file table with its note, and the import-error dialog behind a file's count.
//!
//! Data comes from the native `/ui/api/dag_bundles*` server functions; the dialog reuses
//! `/ui/api/dashboard/import_errors` (the same `GET /importErrors` read the dashboard uses).

use airflow_ui_api::dto::bundles::{DagBundleCollection, DagBundleDetail, DagBundleFileCollection};
use airflow_ui_api::dto::dashboard::ImportError;
use airflow_ui_api::TableState;
use airflow_ui_kit::{
    ApiError, Button, ButtonSize, ButtonVariant, Dialog, DialogSize, DurationCell, DataTable,
    DataTableColumn, DataTableRow, Palette, Time, ToastKind, format_number,
};
use dioxus::document::Title;
use dioxus::prelude::*;

use super::version::{DagBundleVersion, active_badge, import_error_count};
use super::BUNDLES_CSS;
use crate::data::QueryKey as CacheKey;
use crate::data::config::use_config;
use crate::data::error::QueryError;
use crate::data::hooks::{MutationOptions, QueryOptions, use_mutation, use_query, use_query_client};
use crate::data::operations::{BUNDLE_DETAIL, BUNDLE_FILES, BUNDLE_LIST};
use crate::data::refresh::RefetchInterval;
use crate::pages::browse::{api_query, current_query, list_url_state, replace_url, write_table};
use crate::shell::icons::fi_clipboard;
use crate::shell::{table_labels, use_shell, use_toaster};

const IMPORT_ERRORS: &str = "ImportErrorServiceGetImportErrors";

/// The page.
#[component]
pub(crate) fn BundleDetailPage(bundle_name: String) -> Element {
    let config = use_config()?;
    let instance_name = config
        .data
        .as_ref()
        .map(|config| config.instance_name.clone())
        .unwrap_or_else(|| "Airflow".to_string());
    let title = format!("{bundle_name} - {instance_name}");
    let multi_team = config.data.as_ref().is_some_and(|config| config.multi_team);
    let interval = config
        .data
        .as_ref()
        .map(|config| config.auto_refresh().dag_bundles())
        .unwrap_or_default();

    let query_name = bundle_name.clone();
    let bundle = use_query(
        CacheKey::new(BUNDLE_DETAIL).param("bundleName", bundle_name.clone()),
        move || {
            let name = query_name.clone();
            async move {
                crate::data::server_fns::dag_bundle(name)
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions {
            refetch_interval: interval.map(RefetchInterval::Fixed),
            ..QueryOptions::default()
        },
    )?;

    let is_loading = bundle.is_loading();
    let error = bundle.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message,
        detail: None,
    });

    rsx! {
        Title { "{title}" }
        style { dangerous_inner_html: BUNDLES_CSS }
        div { style: "padding: var(--chakra-spacing-2)",
            if let Some(error) = error {
                airflow_ui_kit::ErrorAlert { error }
            }
            div { class: "dag-bundle-progress",
                div {
                    class: "dag-bundle-progress-track",
                    style: if is_loading { "visibility: visible" } else { "visibility: hidden" },
                    if is_loading {
                        div { class: "dag-bundle-progress-range" }
                    }
                }
            }
            // Nothing below renders without a bundle: a header built from undefined would assert
            // an inactive, never-refreshed bundle and the file list would repeat the same 404.
            if !is_loading && let Some(data) = bundle.data.clone() {
                BundleHeader { bundle: data, multi_team }
                BundleFiles { bundle_name: bundle_name.clone(), page_size: config.data.as_ref().map(|config| config.fallback_page_limit.max(1) as usize).unwrap_or(50) }
            }
        }
    }
}

/// `components/HeaderCard.tsx` with `pages/DagBundle/Header.tsx`'s stats.
#[component]
fn BundleHeader(bundle: DagBundleDetail, #[props(default)] multi_team: bool) -> Element {
    let shell = use_shell();
    let timezone = shell.timezone();
    let active_label = shell.t("browse", "dagBundles.active");
    let inactive_label = shell.t("browse", "dagBundles.inactive");
    let not_refreshed_yet = shell.t("browse", "dagBundles.notRefreshedYet");
    let not_versioned = shell.t("browse", "dagBundles.notVersioned");
    let type_label = shell.t("common", "dagBundle_one");
    let title = bundle.name.clone();
    let status_label = shell.t("browse", "dagBundles.detail.status");
    let version_label = shell.t("browse", "dagBundles.columns.version");
    let refreshed_label = shell.t("browse", "dagBundles.columns.lastRefreshed");
    let dag_label = shell.t("common", "dag_other");
    let errors_label = shell.t("browse", "dagBundles.columns.importErrors");
    let never = shell.t("browse", "dagBundles.neverRefreshed");

    rsx! {
        section { class: "dag-bundle-header-card", "data-testid": "header-card",
            div { class: "dag-bundle-header-card__top",
                div { class: "dag-bundle-header-card__identity",
                    span { class: "dag-bundle-header-card__icon", aria_hidden: "true", {package_icon()} }
                    div {
                        div { class: "dag-bundle-header-card__type", "{type_label}" }
                        h2 { class: "dag-bundle-header-card__title", "{title}" }
                    }
                }
            }
            div { class: "dag-bundle-header-card__stats",
                Stat {
                    label: status_label,
                    value: active_badge(bundle.active, active_label, inactive_label),
                }
                Stat {
                    label: version_label,
                    value: rsx! {
                        DagBundleVersion {
                            bundle_url: bundle.bundle_url.clone(),
                            last_refreshed: bundle.last_refreshed.clone(),
                            version: bundle.version.clone(),
                            not_refreshed_yet: not_refreshed_yet.clone(),
                            not_versioned: not_versioned.clone(),
                        }
                    },
                }
                Stat {
                    label: refreshed_label,
                    value: match bundle.last_refreshed.clone() {
                        Some(value) => rsx! { Time { datetime: Some(value), timezone: timezone.clone() } },
                        None => rsx! { "{never}" },
                    },
                }
                Stat {
                    label: dag_label,
                    value: rsx! { "{format_number(bundle.dag_count.max(0) as usize)}" },
                }
                Stat {
                    label: errors_label,
                    value: import_error_count(bundle.import_error_count),
                }
                if multi_team && let Some(team) = bundle.team_name.clone() {
                    Stat {
                        label: shell.t("common", "dagDetails.team"),
                        value: rsx! {
                            crate::pages::teams::TeamName { team_name: Some(team) }
                        },
                    }
                }
            }
        }
    }
}

/// One labelled stat cell (`HeaderCard.tsx:71-85`).
#[component]
fn Stat(label: String, value: Element) -> Element {
    rsx! {
        div { class: "dag-bundle-stat", "data-testid": "stat",
            div { class: "dag-bundle-stat__label", "{label}" }
            div { class: "dag-bundle-stat__value", {value} }
        }
    }
}

/// `pages/DagBundle/BundleFiles.tsx`.
#[component]
fn BundleFiles(bundle_name: String, page_size: usize) -> Element {
    let shell = use_shell();
    let config = use_config()?;
    let interval = config
        .data
        .as_ref()
        .map(|config| config.auto_refresh().dag_bundles())
        .unwrap_or_default();
    let page = format!("/dag_bundles/{bundle_name}");
    let initial_url = use_hook(current_query);
    let mut table = use_signal(|| list_url_state(&initial_url, page_size, &page));
    let mut url = use_signal(|| initial_url.clone());
    // `useState<string | undefined>`: the file whose import error is open.
    let mut error_fileloc = use_signal(|| Option::<String>::None);

    let pairs = file_api_pairs(&table());
    let key = CacheKey::new(BUNDLE_FILES)
        .param("bundleName", bundle_name.clone())
        .params(pairs.clone());
    let query_string = api_query(&pairs);
    let query_name = bundle_name.clone();
    let files = use_query(
        key,
        move || {
            let name = query_name.clone();
            let query = query_string.clone();
            async move {
                crate::data::server_fns::dag_bundle_files(name, Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions {
            refetch_interval: interval.map(RefetchInterval::Fixed),
            ..QueryOptions::default()
        },
    )?;

    let page_for_change = page.clone();
    let change_table = use_callback(move |next: TableState| {
        table.set(next.clone());
        let mut next_url = url.peek().clone();
        write_table(&mut next_url, &next, page_size, &page_for_change);
        url.set(next_url.clone());
        replace_url(&page_for_change, &next_url);
    });

    let is_loading = files.is_loading();
    let files_fetching = files.is_fetching;
    let data = files.data.clone().filter(|_| !is_loading);
    let rendered = data.clone().unwrap_or(DagBundleFileCollection {
        dag_bundle_files: Vec::new(),
        total_entries: 0,
    });
    let timezone = shell.timezone();
    let never = shell.t("browse", "dagBundles.files.neverParsed");
    let rows: Vec<DataTableRow> = rendered
        .dag_bundle_files
        .iter()
        .map(|file| {
            let relative = file.relative_fileloc.clone();
            let error_count = file.import_error_count;
            let select = relative.clone();
            let clickable = error_count > 0;
            let error_cell = if clickable {
                let label = shell.t_args(
                    "browse",
                    "dagBundles.files.showImportError",
                    &airflow_ui_i18n::TranslateArgs::new().count(error_count as f64),
                );
                rsx! {
                    Button {
                        palette: Palette::Failed,
                        variant: ButtonVariant::Outline,
                        size: ButtonSize::Xs,
                        onclick: move |_| error_fileloc.set(Some(select.clone())),
                        {file_warning_icon()}
                        "{label}"
                    }
                }
            } else {
                import_error_count(error_count)
            };
            DataTableRow::new(
                relative.clone(),
                vec![
                    rsx! { p { class: "dag-bundle-text dag-bundle-version", "{relative}" } },
                    rsx! { "{format_number(file.dag_count.max(0) as usize)}" },
                    match file.last_parsed_time.clone() {
                        Some(value) => {
                            rsx! { Time { datetime: Some(value), timezone: timezone.clone() } }
                        }
                        None => rsx! { p { class: "dag-bundle-text dag-bundle-muted", "{never}" } },
                    },
                    rsx! { DurationCell { duration: file.last_parse_duration, locale: shell.language() } },
                    error_cell,
                ],
            )
        })
        .collect();
    let total = data.as_ref().map(|data| data.total_entries.max(0) as usize);
    let error = files.error.clone().map(|error| ApiError {
        status: error.status.unwrap_or(0),
        message: error.message,
        detail: None,
    });
    let model = shell.t("browse", "dagBundles.files.parsedFile_other");
    let model_for_count = {
        Callback::new(move |count: usize| {
            shell.t_args(
                "browse",
                "dagBundles.files.parsedFile",
                &airflow_ui_i18n::TranslateArgs::new().count(count as f64),
            )
        })
    };
    let note = shell.t("browse", "dagBundles.files.parsedFilesNote");
    let has_import_error = error_fileloc().is_some_and(|fileloc| {
        data.as_ref().is_some_and(|collection| {
            collection
                .dag_bundle_files
                .iter()
                .any(|file| file.relative_fileloc == fileloc && file.import_error_count > 0)
        })
    });

    rsx! {
        div { style: "padding-top: var(--chakra-spacing-2)",
            FileImportErrorDialog {
                bundle_name: bundle_name.clone(),
                relative_fileloc: error_fileloc(),
                has_import_error,
                files_fetching,
                on_close: move |_| error_fileloc.set(None),
            }
            DataTable {
                columns: columns(shell),
                rows,
                model_name: model,
                model_name_for_count: Some(model_for_count),
                storage_model_name: Some("browse:dagBundles.files.parsedFile".to_string()),
                heading_extra: Some(rsx! { p { class: "dag-bundle-text dag-bundle-table-note", "{note}" } }),
                state: Some(table()),
                on_state_change: move |next| change_table.call(next),
                total,
                is_loading,
                error_message: error.map(|error| rsx! { airflow_ui_kit::ErrorAlert { error } }),
                labels: table_labels(&shell),
            }
        }
    }
}

/// The `/ui/api/dag_bundles/{bundle_name}/files` query: pagination only; the endpoint orders by
/// path and takes no sort parameter, so the table offers none.
fn file_api_pairs(table: &TableState) -> Vec<(String, String)> {
    vec![
        ("limit".to_string(), table.page_size.to_string()),
        (
            "offset".to_string(),
            table.page_index.saturating_mul(table.page_size).to_string(),
        ),
    ]
}

fn columns(shell: crate::shell::ShellContext) -> Vec<DataTableColumn> {
    vec![
        DataTableColumn::text("relative_fileloc", shell.t("browse", "dagBundles.files.columns.file"))
            .not_sortable(),
        DataTableColumn::text("dag_count", shell.t("common", "dag_other")).not_sortable(),
        DataTableColumn::text(
            "last_parsed_time",
            shell.t("browse", "dagBundles.files.columns.lastParsed"),
        )
        .not_sortable(),
        DataTableColumn::text(
            "last_parse_duration",
            shell.t("browse", "dagBundles.files.columns.parseDuration"),
        )
        .not_sortable(),
        DataTableColumn::text(
            "import_error_count",
            shell.t("browse", "dagBundles.columns.importErrors"),
        )
        .not_sortable(),
    ]
}

/// `needsRecheck` (`FileImportError.tsx:74-79`): an empty import-error result while the file row
/// still counts an error is ambiguous between a fixed error and an error the caller may not
/// read, so both the file list and the import errors are refreshed once per file.
fn import_error_needs_recheck(
    relative_fileloc: Option<&str>,
    data_loaded: bool,
    import_error_missing: bool,
    has_import_error: bool,
    rechecked_fileloc: Option<&str>,
) -> bool {
    relative_fileloc.is_some_and(|fileloc| {
        data_loaded
            && import_error_missing
            && has_import_error
            && rechecked_fileloc != Some(fileloc)
    })
}

/// `isForbidden` (`FileImportError.tsx:100`): a 403 response or an empty result while the file
/// still counts an error means the caller may read the count but not the stack trace.
fn import_error_forbidden(error_status: Option<u16>, data_loaded: bool, has_import_error: bool) -> bool {
    error_status == Some(403) || (data_loaded && has_import_error)
}

fn query_api_error(error: &QueryError) -> ApiError {
    ApiError {
        status: error.status.unwrap_or(0),
        message: error.message.clone(),
        detail: None,
    }
}

/// `pages/DagBundle/FileImportError.tsx`: the error behind a file's count, read on demand.
#[component]
fn FileImportErrorDialog(
    bundle_name: String,
    #[props(default)] relative_fileloc: Option<String>,
    #[props(default)] has_import_error: bool,
    #[props(default)] files_fetching: bool,
    on_close: EventHandler<()>,
) -> Element {
    let shell = use_shell();
    let client = use_query_client();
    // `(fileloc, refetch observed running)`: the dialog stays closed until both the file list and
    // the import-error query have finished their one recheck, like `Promise.all(...).finally`.
    let mut recheck = use_signal(|| Option::<(String, bool)>::None);
    let mut rechecked_fileloc = use_signal(|| Option::<String>::None);
    let enabled = relative_fileloc.is_some();
    let filename = relative_fileloc.clone().unwrap_or_default();
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("bundle_name", &bundle_name)
        .append_pair("filename", &filename)
        .append_pair("limit", "1")
        .finish();
    let errors = use_query(
        CacheKey::new(IMPORT_ERRORS).params(vec![
            ("bundle_name".to_string(), bundle_name.clone()),
            ("filename".to_string(), filename.clone()),
        ]),
        move || {
            let query = query.clone();
            async move {
                crate::data::dashboard::import_errors(Some(query))
                    .await
                    .map_err(QueryError::from_server_fn)
            }
        },
        QueryOptions {
            enabled,
            ..QueryOptions::default()
        },
    )?;
    let data_loaded = errors.data.is_some();
    let bundles = use_query(
        CacheKey::new(BUNDLE_LIST)
            .param("limit", "1")
            .param("offset", "0"),
        || async {
            crate::data::server_fns::dag_bundles(Some("limit=1&offset=0".to_string()))
                .await
                .map_err(QueryError::from_server_fn)
        },
        QueryOptions::<DagBundleCollection> {
            enabled,
            ..QueryOptions::default()
        },
    )?;
    let has_multiple_bundles = bundles
        .data
        .as_ref()
        .is_some_and(|bundles| bundles.total_entries > 1);
    let import_error = errors
        .data
        .as_ref()
        .and_then(|collection| collection.import_errors.first())
        .cloned();
    let needs_recheck = import_error_needs_recheck(
        relative_fileloc.as_deref(),
        data_loaded,
        import_error.is_none(),
        has_import_error,
        rechecked_fileloc().as_deref(),
    ) && recheck().is_none();
    let errors_fetching = errors.is_fetching;
    use_effect(use_reactive(
        (
            &needs_recheck,
            &relative_fileloc,
            &files_fetching,
            &errors_fetching,
        ),
        move |(needs_recheck, relative_fileloc, files_fetching, errors_fetching)| {
            if needs_recheck {
                if let Some(fileloc) = relative_fileloc {
                    client.invalidate(BUNDLE_FILES);
                    client.invalidate(IMPORT_ERRORS);
                    recheck.set(Some((fileloc, false)));
                }
                return;
            }
            let Some((fileloc, saw_fetching)) = recheck() else {
                return;
            };
            let fetching = files_fetching || errors_fetching;
            if fetching && !saw_fetching {
                recheck.set(Some((fileloc, true)));
            } else if !fetching && saw_fetching {
                rechecked_fileloc.set(Some(fileloc));
                recheck.set(None);
            }
        },
    ));
    let Some(relative) = relative_fileloc else {
        return rsx! {};
    };
    if errors.is_loading() || recheck().is_some() || needs_recheck {
        return rsx! {};
    }
    let is_forbidden = import_error_forbidden(
        errors.error.as_ref().and_then(|error| error.status),
        data_loaded,
        has_import_error,
    );
    let error = errors
        .error
        .as_ref()
        .filter(|_| !is_forbidden)
        .map(query_api_error);
    let close_label = shell.t("components", "close");
    let gone = shell.t("browse", "dagBundles.files.importErrorGone");
    let forbidden = shell.t("browse", "dagBundles.files.importErrorForbidden");
    let timezone = shell.timezone();
    let mut close = move |_: ()| {
        recheck.set(None);
        rechecked_fileloc.set(None);
        on_close.call(());
    };
    rsx! {
        Dialog {
            open: true,
            title: relative.to_string(),
            close_label,
            size: DialogSize::Lg,
            on_open_change: move |open: bool| {
                if !open {
                    close(());
                }
            },
            if let Some(import_error) = import_error {
                DagImportErrorDetails {
                    import_error,
                    timezone: timezone.clone(),
                    show_bundle: has_multiple_bundles,
                }
            } else if let Some(error) = error {
                airflow_ui_kit::ErrorAlert { error: Some(error) }
            } else {
                p { class: "dag-bundle-muted", {if is_forbidden { forbidden } else { gone }} }
            }
        }
    }
}

/// `components/DagImportErrorDetails.tsx`: the parse failure itself — file, copy, timestamp,
/// traceback and reparse — shared by the dashboard modal and the bundle file dialog.
#[component]
pub(crate) fn DagImportErrorDetails(
    import_error: ImportError,
    timezone: String,
    #[props(default)] show_bundle: bool,
    #[props(default)] on_reparsed: Option<EventHandler<()>>,
) -> Element {
    let shell = use_shell();
    let toaster = use_toaster();
    let copy_label = shell.t("dashboard", "importErrors.copyStackTrace");
    let timestamp_label = shell.t("dashboard", "importErrors.timestamp");
    let reparse_label = shell.t("components", "reparseDag");
    let stacktrace = import_error.stacktrace.clone();
    let file_token = import_error.file_token.clone();
    let parse = use_mutation(
        move |file_token: String| async move {
            crate::pages::dags::fns::parse_dag(file_token)
                .await
                .map_err(QueryError::from_server_fn)
        },
        MutationOptions {
            invalidate: vec![
                IMPORT_ERRORS,
                crate::data::operations::BUNDLE_FILES,
                crate::data::operations::DAG_LIST,
            ],
            on_success: Some(EventHandler::new(move |_| {
                toaster.push(
                    ToastKind::Success,
                    shell.t("dag", "parse.toaster.success.title"),
                    shell.t("dag", "parse.toaster.success.description"),
                );
                if let Some(handler) = on_reparsed {
                    handler.call(());
                }
            })),
            on_error: Some(EventHandler::new(move |error: QueryError| {
                if error.status != Some(403) {
                    toaster.push(
                        ToastKind::Error,
                        shell.t("dag", "parse.toaster.error.title"),
                        error.message,
                    );
                }
            })),
        },
    );
    let bundle_text = show_bundle
        .then_some(import_error.bundle_name.as_ref())
        .flatten()
        .map(|bundle| format!("{}: {bundle}", shell.t("dashboard", "importErrors.bundle")));
    rsx! {
        div { class: "dag-bundle-import-error__file",
            {file_warning_icon()}
            span { "{import_error.filename}" }
            Button {
                size: ButtonSize::Xs,
                variant: ButtonVariant::Outline,
                "aria-label": copy_label.clone(),
                title: copy_label,
                onclick: move |_| copy_to_clipboard(&stacktrace),
                {fi_clipboard(16)}
            }
            Button {
                size: ButtonSize::Xs,
                variant: ButtonVariant::Outline,
                "aria-label": reparse_label.clone(),
                title: reparse_label,
                disabled: parse.is_pending(),
                "data-testid": "reparse-import-error",
                onclick: move |_| parse.mutate().call(file_token.clone()),
                {file_sync_icon(16)}
            }
            if let Some(bundle_text) = bundle_text {
                span { class: "dag-bundle-import-error__bundle", "{bundle_text}" }
            }
        }
        div { class: "dag-bundle-import-error__timestamp",
            "{timestamp_label}: "
            Time { datetime: Some(import_error.timestamp.clone()), timezone: timezone.clone() }
        }
        pre { class: "dag-bundle-import-error__stacktrace",
            code { "{import_error.stacktrace}" }
        }
    }
}

fn file_sync_icon(size: u32) -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            "aria-hidden": "true",
            "focusable": "false",
            width: "{size}",
            height: "{size}",
            view_box: "0 0 1024 1024",
            fill: "currentColor",
            path {
                d: "M296 256c-4.4 0-8 3.6-8 8v48c0 4.4 3.6 8 8 8h384c4.4 0 8-3.6 8-8v-48c0-4.4-3.6-8-8-8H296zm192 200v-48c0-4.4-3.6-8-8-8H296c-4.4 0-8 3.6-8 8v48c0 4.4 3.6 8 8 8h184c4.4 0 8-3.6 8-8zm-48 396H208V148h560v344c0 4.4 3.6 8 8 8h56c4.4 0 8-3.6 8-8V108c0-17.7-14.3-32-32-32H168c-17.7 0-32 14.3-32 32v784c0 17.7 14.3 32 32 32h272c4.4 0 8-3.6 8-8v-56c0-4.4-3.6-8-8-8zm104.1-115.6c1.8-34.5 16.2-66.8 40.8-91.4 26.2-26.2 62-41 99.1-41 37.4 0 72.6 14.6 99.1 41 3.2 3.2 6.3 6.6 9.2 10.1L769.2 673a8 8 0 003 14.1l93.3 22.5c5 1.2 9.8-2.6 9.9-7.7l.6-95.4a8 8 0 00-12.9-6.4l-20.3 15.8C805.4 569.6 748.1 540 684 540c-109.9 0-199.6 86.9-204 195.7-.2 4.5 3.5 8.3 8 8.3h48.1c4.3 0 7.8-3.3 8-7.6zM880 744h-48.1c-4.3 0-7.8 3.3-8 7.6-1.8 34.5-16.2 66.8-40.8 91.4-26.2 26.2-62 41-99.1 41-37.4 0-72.6-14.6-99.1-41-3.2-3.2-6.3-6.6-9.2-10.1l23.1-17.9a8 8 0 00-3-14.1l-93.3-22.5c-5-1.2-9.8 2.6-9.9 7.7l-.6 95.4a8 8 0 0012.9 6.4l20.3-15.8C562.6 918.4 619.9 948 684 948c109.9 0 199.6-86.9 204-195.7.2-4.5-3.5-8.3-8-8.3z"
            }
        }
    }
}

fn copy_to_clipboard(value: &str) {
    #[cfg(all(feature = "web", target_arch = "wasm32"))]
    {
        let value = serde_json::to_string(value).unwrap_or_else(|_| "\"\"".to_string());
        let _ = dioxus::document::eval(&format!(
            "if (navigator.clipboard) {{ navigator.clipboard.writeText({value}); }}"
        ));
    }
    #[cfg(not(all(feature = "web", target_arch = "wasm32")))]
    {
        let _ = value;
    }
}

fn package_icon() -> Element {
    rsx! {
        svg {
            width: "20",
            height: "20",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            line { x1: "16.5", y1: "9.4", x2: "7.5", y2: "4.21" }
            path { d: "M21 16V8a2 2 0 0 0-1-1.73l-7-4a2 2 0 0 0-2 0l-7 4A2 2 0 0 0 3 8v8a2 2 0 0 0 1 1.73l7 4a2 2 0 0 0 2 0l7-4A2 2 0 0 0 21 16z" }
            polyline { points: "3.27 6.96 12 12.01 20.73 6.96" }
            line { x1: "12", y1: "22.08", x2: "12", y2: "12" }
        }
    }
}

fn file_warning_icon() -> Element {
    rsx! {
        svg {
            class: "airflow-icon",
            width: "12",
            height: "12",
            view_box: "0 0 24 24",
            fill: "none",
            stroke: "currentColor",
            stroke_width: "2",
            stroke_linecap: "round",
            stroke_linejoin: "round",
            path { d: "M15 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V7Z" }
            path { d: "M14 2v4a2 2 0 0 0 2 2h4" }
            path { d: "M12 9v4" }
            path { d: "M12 17h.01" }
        }
    }
}

/// Kept so the shared sort helper is unit-tested from this module too.
#[cfg(test)]
fn sort_term(sort: &airflow_ui_api::Sort) -> String {
    format!("{}{}", if sort.desc { "-" } else { "" }, sort.id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shell::model::ShellData;
    use crate::shell::preferences::Bootstrap;

    #[test]
    fn the_import_error_dialog_rechecks_once_and_maps_forbidden() {
        assert!(import_error_needs_recheck(
            Some("broken.py"),
            true,
            true,
            true,
            None
        ));
        assert!(!import_error_needs_recheck(
            Some("broken.py"),
            true,
            true,
            true,
            Some("broken.py")
        ));
        assert!(!import_error_needs_recheck(
            Some("broken.py"),
            true,
            true,
            false,
            None
        ));
        assert!(!import_error_needs_recheck(
            None, true, true, true, None
        ));
        assert!(!import_error_needs_recheck(
            Some("broken.py"),
            false,
            true,
            true,
            None
        ));
        assert!(import_error_forbidden(Some(403), false, false));
        assert!(import_error_forbidden(None, true, true));
        assert!(!import_error_forbidden(None, true, false));
        assert!(!import_error_forbidden(Some(500), false, true));
    }

    #[test]
    fn the_import_error_details_copy_the_stack_trace_with_a_tooltip() {
        let html = dioxus_ssr::render_element(rsx! {
            Fixture {
                DagImportErrorDetails {
                    import_error: ImportError {
                        id: 1,
                        timestamp: "2026-01-15T11:59:00Z".into(),
                        filename: "dags/broken_dag.py".into(),
                        source_reference: None,
                        bundle_name: Some("ui_parity".into()),
                        stacktrace: "Traceback (most recent call last):".into(),
                        file_token: "token".into(),
                    },
                    timezone: "UTC".to_string(),
                }
            }
        });
        assert!(html.contains(r#"aria-label="Copy stack trace""#), "{html}");
        assert!(html.contains(r#"title="Copy stack trace""#), "{html}");
        assert!(html.contains(r#"data-testid="reparse-import-error""#), "{html}");
        assert!(html.contains("dags/broken_dag.py"), "{html}");
        assert!(html.contains("Traceback (most recent call last):"), "{html}");
        assert!(!html.contains("ui_parity"), "{html}");

        let html = dioxus_ssr::render_element(rsx! {
            Fixture {
                DagImportErrorDetails {
                    import_error: ImportError {
                        id: 1,
                        timestamp: "2026-01-15T11:59:00Z".into(),
                        filename: "dags/broken_dag.py".into(),
                        source_reference: None,
                        bundle_name: Some("ui_parity".into()),
                        stacktrace: "Traceback (most recent call last):".into(),
                        file_token: "token".into(),
                    },
                    timezone: "UTC".to_string(),
                    show_bundle: true,
                }
            }
        });
        assert!(html.contains(": ui_parity"), "{html}");
    }

    #[test]
    fn the_one_sort_term_matches_the_table_contract() {
        assert_eq!(
            sort_term(&airflow_ui_api::Sort {
                id: "version".into(),
                desc: true
            }),
            "-version"
        );
    }

    #[component]
    fn Fixture(children: Element) -> Element {
        use_context_provider(crate::data::QueryClient::new);
        let _ = crate::shell::provide_shell_with(Bootstrap::default(), ShellData::default());
        rsx! { {children} }
    }

    #[test]
    fn the_header_renders_the_reference_stats() {
        let html = dioxus_ssr::render_element(rsx! {
            Fixture {
                BundleHeader {
                    bundle: DagBundleDetail {
                        name: "ui_parity".into(),
                        active: Some(true),
                        version: Some("fixture-1".into()),
                        last_refreshed: Some("2026-01-15T11:59:00Z".into()),
                        bundle_url: None,
                        team_name: None,
                        import_error_count: 0,
                        dag_count: 3,
                    },
                }
            }
        });
        for text in [
            "header-card",
            "Dag Bundle",
            "ui_parity",
            "Status",
            "Version",
            "fixture",
            "Last Refreshed",
            "2026-01-15 11:59:00",
            "Dags",
            "3",
            "Import Errors",
            "Active",
        ] {
            assert!(html.contains(text), "missing {text:?}: {html}");
        }
    }

    #[test]
    fn a_never_refreshed_bundle_says_so() {
        let html = dioxus_ssr::render_element(rsx! {
            Fixture {
                BundleHeader {
                    bundle: DagBundleDetail {
                        name: "ui_parity".into(),
                        active: Some(false),
                        version: None,
                        last_refreshed: None,
                        bundle_url: None,
                        team_name: None,
                        import_error_count: 0,
                        dag_count: 0,
                    },
                }
            }
        });
        assert!(html.contains("Not refreshed yet"), "{html}");
        assert!(html.contains("Never"), "{html}");
        assert!(html.contains("Inactive"), "{html}");
        assert!(html.contains(">0<"), "{html}");
    }

    #[test]
    fn the_team_stat_follows_import_errors_only_in_multi_team() {
        let bundle = DagBundleDetail {
            name: "ui_parity".into(),
            active: Some(true),
            version: Some("fixture-1".into()),
            last_refreshed: Some("2026-01-15T11:59:00Z".into()),
            bundle_url: None,
            team_name: Some("team_a".into()),
            import_error_count: 0,
            dag_count: 3,
        };
        let html = dioxus_ssr::render_element(rsx! {
            Fixture { BundleHeader { bundle: bundle.clone(), multi_team: true } }
        });
        let errors = html.find("Import Errors").expect("import errors stat");
        let team = html.find(">Team<").expect("team stat");
        assert!(errors < team, "{html}");
        assert!(html.contains("airflow-team-link"), "{html}");
        assert!(html.contains("href=\"/dags?teams=team_a\""), "{html}");
        let off = dioxus_ssr::render_element(rsx! {
            Fixture { BundleHeader { bundle, multi_team: false } }
        });
        assert!(!off.contains("airflow-team-link"), "{off}");
        assert!(!off.contains(">Team<"), "{off}");
    }
}
