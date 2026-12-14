//! Shared translated labels for the kit's table and filter-bar chrome.

use airflow_ui_kit::{FilterBarLabels, TableLabels};

use crate::shell::ShellContext;

/// The `DataTable` control labels, translated from the active locale.
pub fn table_labels(shell: &ShellContext) -> TableLabels {
    TableLabels {
        sort: shell.t("components", "sort"),
        sorted_ascending: shell.t("components", "sortedAscending"),
        sorted_descending: shell.t("components", "sortedDescending"),
        sorted_unsorted: shell.t("components", "sortedUnsorted"),
        sort_multi_column_hint: shell.t("components", "sortMultiColumnHint"),
        filter_columns: shell.t("common", "table.filterColumns"),
        toggle_card_view: shell.t("components", "toggleCardView"),
        toggle_table_view: shell.t("components", "toggleTableView"),
        // React 3.4.0 renders these six aria labels in English and its bundles have no keys for them.
        previous_page: "Previous page".to_string(),
        next_page: "Next page".to_string(),
        select_row: "Select row".to_string(),
        select_all_rows: "Select all rows".to_string(),
        expand_row: "Expand row".to_string(),
        collapse_row: "Collapse row".to_string(),
        no_items_found: shell.t("common", "noItemsFound"),
    }
}

/// The `FilterBar` control labels, translated from the active locale.
pub fn filter_bar_labels(shell: &ShellContext) -> FilterBarLabels {
    FilterBarLabels {
        add_filter: shell.t("common", "filters.addFilter"),
        reset: shell.t("common", "reset"),
        remove_filter: shell.t("common", "filters.removeFilter"),
        match_any: shell.t("common", "table.tagMode.any"),
        match_all: shell.t("common", "table.tagMode.all"),
        select_date_range: shell.t("common", "filters.selectDateRange"),
        from: shell.t("common", "table.from"),
        to: shell.t("common", "table.to"),
        date: shell.t("common", "filters.date"),
        time: shell.t("common", "filters.time"),
        start_time: shell.t("common", "filters.startTime"),
        end_time: shell.t("common", "filters.endTime"),
        no_results: shell.t("common", "table.noResultsFound"),
        no_tags: shell.t("common", "table.noTagsFound"),
    }
}

#[cfg(all(test, feature = "server"))]
mod tests {
    use dioxus::prelude::*;

    use super::*;
    use crate::shell::context::{provide_shell_with, use_shell};
    use crate::shell::preferences::Bootstrap;

    #[component]
    fn Probe() -> Element {
        let shell = use_shell();
        let table = table_labels(&shell);
        let filters = filter_bar_labels(&shell);
        rsx! {
            span { "sort={table.sort}" }
            span { "filter_columns={table.filter_columns}" }
            span { "toggle_table_view={table.toggle_table_view}" }
            span { "previous_page={table.previous_page}" }
            span { "add_filter={filters.add_filter}" }
            span { "from={filters.from}" }
            span { "no_tags={filters.no_tags}" }
        }
    }

    fn render(language: &str) -> String {
        let bootstrap = Bootstrap {
            language: language.to_string(),
            ..Default::default()
        };
        dioxus_ssr::render_element(rsx! {
            Fixture { bootstrap }
        })
    }

    #[component]
    fn Fixture(bootstrap: Bootstrap) -> Element {
        use_context_provider(crate::data::QueryClient::new);
        let _ = provide_shell_with(bootstrap, Default::default());
        rsx! { Probe {} }
    }

    #[test]
    fn translates_the_table_and_filter_chrome() {
        let html = render("de");
        assert!(
            html.contains("filter_columns=Tabellenspalten filtern"),
            "{html}"
        );
        assert!(html.contains("add_filter=Filter hinzufügen"), "{html}");
        assert!(html.contains("previous_page=Previous page"), "{html}");
    }
}
