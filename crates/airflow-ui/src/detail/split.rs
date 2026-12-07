//! The resizable split arithmetic, ported from `DetailsLayout.tsx:224-300`.
//!
//! Upstream uses `react-resizable-panels` with two panels: `main-panel` (grid/gantt/graph) and
//! `details-panel` (tabs). The research explicitly says not to port the library
//! (`docs/research/ui-visual-parity.md:374`), so the shell keeps one percentage in a signal and
//! this module owns the default sizes, clamps and pointer/keyboard math.

use super::model::DagView;

/// The smallest the main panel may get. A gantt on a run route needs 35% to keep the grid legible;
/// every other combination may shrink to the 6% upstream allows.
pub fn min_left_percent(view: DagView, has_run: bool) -> f64 {
    if view == DagView::Gantt && has_run {
        35.0
    } else {
        6.0
    }
}

/// The default main-panel share: 70% for the graph, 20% for the grid/gantt, never below the
/// minimum (`DetailsLayout.tsx:225-227`).
pub fn default_left_percent(view: DagView, has_run: bool) -> f64 {
    let base: f64 = if view == DagView::Graph { 70.0 } else { 20.0 };
    base.max(min_left_percent(view, has_run))
}

/// Clamps a split to the allowed range. The right panel keeps the 20% minimum the reference sets.
pub fn clamp_left_percent(percent: f64, view: DagView, has_run: bool) -> f64 {
    percent.clamp(min_left_percent(view, has_run), 80.0)
}

/// A pointer drag of `delta_px` across a container `width` pixels wide.
///
/// The separator sits at the end of the main panel, so in RTL dragging the pointer left makes the
/// main panel wider; the sign flips with the direction.
pub fn next_left_percent(
    current: f64,
    delta_px: f64,
    width: f64,
    rtl: bool,
    view: DagView,
    has_run: bool,
) -> f64 {
    if width <= 0.0 {
        return current;
    }
    let delta = delta_px / width * 100.0;
    let next = if rtl {
        current - delta
    } else {
        current + delta
    };
    clamp_left_percent(next, view, has_run)
}

/// Arrow/Home/End handling for the separator. Returns the new percentage, or `None` for keys the
/// separator does not handle.
pub fn keyboard_left_percent(
    current: f64,
    key: &str,
    rtl: bool,
    view: DagView,
    has_run: bool,
) -> Option<f64> {
    let step = 2.0;
    let next = match key {
        "ArrowLeft" => {
            if rtl {
                current + step
            } else {
                current - step
            }
        }
        "ArrowRight" => {
            if rtl {
                current - step
            } else {
                current + step
            }
        }
        "Home" => min_left_percent(view, has_run),
        "End" => 80.0,
        _ => return None,
    };
    Some(clamp_left_percent(next, view, has_run))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_the_reference_panels() {
        assert_eq!(default_left_percent(DagView::Grid, false), 20.0);
        assert_eq!(default_left_percent(DagView::Gantt, true), 35.0);
        assert_eq!(default_left_percent(DagView::Gantt, false), 20.0);
        assert_eq!(default_left_percent(DagView::Graph, false), 70.0);
    }

    #[test]
    fn the_right_panel_keeps_twenty_percent() {
        assert_eq!(clamp_left_percent(95.0, DagView::Grid, false), 80.0);
        assert_eq!(clamp_left_percent(1.0, DagView::Grid, false), 6.0);
        assert_eq!(clamp_left_percent(1.0, DagView::Gantt, true), 35.0);
    }

    #[test]
    fn a_drag_moves_by_its_share_of_the_container() {
        assert_eq!(
            next_left_percent(20.0, 200.0, 1000.0, false, DagView::Grid, false),
            40.0
        );
        assert_eq!(
            next_left_percent(20.0, -200.0, 1000.0, false, DagView::Grid, false),
            6.0
        );
        // RTL: the main panel is on the right of the separator, so a left drag grows it.
        assert_eq!(
            next_left_percent(20.0, -200.0, 1000.0, true, DagView::Grid, false),
            40.0
        );
        assert_eq!(
            next_left_percent(20.0, 10.0, 0.0, false, DagView::Grid, false),
            20.0
        );
    }

    #[test]
    fn keyboard_moves_two_points_and_mirrors_in_rtl() {
        assert_eq!(
            keyboard_left_percent(20.0, "ArrowLeft", false, DagView::Grid, false),
            Some(18.0)
        );
        assert_eq!(
            keyboard_left_percent(20.0, "ArrowLeft", true, DagView::Grid, false),
            Some(22.0)
        );
        assert_eq!(
            keyboard_left_percent(20.0, "ArrowRight", true, DagView::Grid, false),
            Some(18.0)
        );
        assert_eq!(
            keyboard_left_percent(20.0, "Home", false, DagView::Gantt, true),
            Some(35.0)
        );
        assert_eq!(
            keyboard_left_percent(20.0, "End", false, DagView::Grid, false),
            Some(80.0)
        );
        assert_eq!(
            keyboard_left_percent(20.0, "Escape", false, DagView::Grid, false),
            None
        );
    }
}
