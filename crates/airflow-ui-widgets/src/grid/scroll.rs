//! Grid scroll restore across the route changes of a detail page.
//!
//! Ports `useGridScrollRestore.ts` from Apache Airflow 3.4.0. Navigating into a task remounts the
//! grid (Dag, Run and Task Instance each render their own), so the last `scrollTop` per Dag is
//! kept outside the component. When the rows changed since the saved offset, the selected task or
//! group is centered instead; rows are the fixed [`ROW_HEIGHT`](super::constants::ROW_HEIGHT), so
//! its index alone gives the offset.

use std::collections::HashMap;

use super::constants::ROW_HEIGHT;
use super::model::GridTask;
use super::virtual_window::{center_offset, row_is_visible};

/// What the component should do with the scroll container after mount.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ScrollTarget {
    /// Leave the container alone.
    Keep,
    /// Restore this saved offset.
    Restore(f64),
    /// Center the row at this index.
    Center(usize),
}

/// The module-scope map upstream keeps (`gridScrollTops`), owned by the mount surface instead.
#[derive(Debug, Clone, Default)]
pub struct ScrollRestore {
    saved: HashMap<String, f64>,
}

impl ScrollRestore {
    /// An empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// The saved position for a Dag, if any.
    pub fn saved(&self, dag_id: &str) -> Option<f64> {
        self.saved.get(dag_id).copied()
    }

    /// Records the current position, as the scroll listener does.
    pub fn store(&mut self, dag_id: &str, scroll_top: f64) {
        self.saved.insert(dag_id.to_owned(), scroll_top);
    }

    /// Forgets one Dag; the scroll listener is only attached while its grid is mounted.
    pub fn forget(&mut self, dag_id: &str) {
        self.saved.remove(dag_id);
    }

    /// Decides the restore action on mount.
    ///
    /// Upstream first applies the saved offset and then, when the selected row is out of view,
    /// centers it. The two actions are exclusive in this port: centering wins because it also
    /// fixes a stale saved offset. `selected_task_id` takes precedence over `selected_group_id`,
    /// and an id missing from the rows leaves the saved offset in place.
    #[allow(clippy::too_many_arguments)]
    pub fn target(
        &self,
        dag_id: &str,
        rows: &[GridTask],
        selected_task_id: Option<&str>,
        selected_group_id: Option<&str>,
        header_pad: f64,
        client_height: f64,
        _shared_scroll: bool,
    ) -> ScrollTarget {
        let anchor = selected_task_id.or(selected_group_id);
        if let Some(anchor) = anchor
            && let Some(index) = rows.iter().position(|row| row.id() == anchor)
        {
            let row_top = header_pad + index as f64 * ROW_HEIGHT;
            let saved_top = self.saved(dag_id).unwrap_or(0.0);
            let visible = row_top + ROW_HEIGHT > saved_top
                && row_top < saved_top + client_height
                && row_top >= saved_top
                && row_top + ROW_HEIGHT <= saved_top + client_height;
            if !visible {
                return ScrollTarget::Center(index);
            }
        }
        self.saved(dag_id)
            .map_or(ScrollTarget::Keep, ScrollTarget::Restore)
    }

    /// The target with a raw offset and scrollport instead of the resolved row visibility.
    #[allow(clippy::too_many_arguments)]
    pub fn target_for_offset(
        &self,
        dag_id: &str,
        rows: &[GridTask],
        selected_task_id: Option<&str>,
        selected_group_id: Option<&str>,
        header_pad: f64,
        scroll_top: f64,
        client_height: f64,
        shared_scroll: bool,
    ) -> ScrollTarget {
        let anchor = selected_task_id.or(selected_group_id);
        if let Some(anchor) = anchor
            && let Some(index) = rows.iter().position(|row| row.id() == anchor)
        {
            let visible = row_is_visible(index, scroll_top, client_height, shared_scroll);
            if !visible {
                let _ = header_pad;
                return ScrollTarget::Center(index);
            }
        }
        self.saved(dag_id)
            .map_or(ScrollTarget::Keep, ScrollTarget::Restore)
    }

    /// The centered offset for an index (`scrollToIndex(align: "center")`).
    pub fn centered_offset(index: usize, client_height: f64, shared_scroll: bool) -> f64 {
        center_offset(index, client_height, shared_scroll)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use airflow_ui_api::dto::grid::GridNode;

    fn task(id: &str) -> GridTask {
        GridTask {
            node: GridNode {
                id: id.into(),
                label: id.into(),
                children: None,
                is_mapped: None,
                is_loop: None,
                loop_max_iterations: None,
                loop_exit_task_id: None,
                loop_exit_criteria_doc: None,
                setup_teardown_type: None,
                doc_md: None,
            },
            depth: 0,
            is_group: false,
            is_open: false,
        }
    }

    fn tasks(count: usize) -> Vec<GridTask> {
        (0..count)
            .map(|index| task(&format!("task_{index}")))
            .collect()
    }

    #[test]
    fn first_visit_leaves_the_scroll_alone() {
        let restore = ScrollRestore::new();
        assert_eq!(
            restore.target("dag", &tasks(3), None, None, 50.0, 100.0, false),
            ScrollTarget::Keep
        );
    }

    #[test]
    fn saved_position_is_restored_on_remount() {
        let mut restore = ScrollRestore::new();
        restore.store("dag", 240.0);
        assert_eq!(
            restore.target("dag", &tasks(20), None, None, 50.0, 100.0, false),
            ScrollTarget::Restore(240.0)
        );
    }

    #[test]
    fn selected_task_out_of_view_is_centered() {
        let restore = ScrollRestore::new();
        assert_eq!(
            restore.target("dag", &tasks(20), Some("task_10"), None, 50.0, 100.0, false),
            ScrollTarget::Center(10)
        );
    }

    #[test]
    fn selected_group_is_the_fallback_anchor() {
        let restore = ScrollRestore::new();
        let rows = tasks(15);
        assert_eq!(
            restore.target("dag", &rows, None, Some("task_10"), 50.0, 100.0, false),
            ScrollTarget::Center(10)
        );
    }

    #[test]
    fn visible_selection_keeps_the_saved_position() {
        let mut restore = ScrollRestore::new();
        restore.store("dag", 0.0);
        assert_eq!(
            restore.target("dag", &tasks(20), Some("task_1"), None, 50.0, 100.0, false),
            ScrollTarget::Restore(0.0)
        );
    }

    #[test]
    fn missing_selection_is_ignored() {
        let mut restore = ScrollRestore::new();
        restore.store("dag", 120.0);
        assert_eq!(
            restore.target("dag", &tasks(20), Some("missing"), None, 50.0, 100.0, false),
            ScrollTarget::Restore(120.0)
        );
    }

    #[test]
    fn a_saved_offset_with_an_out_of_view_selection_centers_instead() {
        let mut restore = ScrollRestore::new();
        restore.store("dag", 0.0);
        assert_eq!(
            restore.target("dag", &tasks(20), Some("task_10"), None, 50.0, 100.0, false),
            ScrollTarget::Center(10)
        );
    }

    #[test]
    fn centering_offset_matches_the_virtualizer() {
        assert_eq!(ScrollRestore::centered_offset(10, 200.0, false), 226.0);
    }
}
