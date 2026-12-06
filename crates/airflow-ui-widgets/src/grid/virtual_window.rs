//! Row virtualization math for the grid.
//!
//! The reference uses `@tanstack/react-virtual` with `ROW_HEIGHT` and `overscan: 5`; the sticky
//! header is passed as `scrollPaddingStart` (`Grid.tsx:236-247`). The widget keeps the same
//! window: only rows intersecting the scrollport plus the overscan are rendered, and the body
//! keeps its full height so the scrollbar does not move.

use super::constants::{GRID_HEADER_HEIGHT_PX, GRID_HEADER_PADDING_PX, ROW_HEIGHT};

/// The virtualizer overscan upstream passes (`overscan: 5`).
pub const OVERSCAN: usize = 5;

/// Scroll metrics from the `onscroll` event (`ScrollData`).
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ScrollMetrics {
    /// `scrollTop` in CSS pixels.
    pub scroll_top: f64,
    /// `clientHeight` of the scroll container.
    pub client_height: f64,
}

impl ScrollMetrics {
    /// Creates metrics from the event values.
    pub fn new(scroll_top: f64, client_height: f64) -> Self {
        Self {
            scroll_top,
            client_height,
        }
    }
}

/// The rows to render and the offset of the first rendered row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VirtualWindow {
    /// First rendered row index.
    pub start: usize,
    /// One past the last rendered row.
    pub end: usize,
}

impl VirtualWindow {
    /// Every row (`0..total`), used when virtualization is disabled and by SSR tests.
    pub fn all(total: usize) -> Self {
        Self {
            start: 0,
            end: total,
        }
    }

    /// Number of rows in the window.
    pub fn len(&self) -> usize {
        self.end.saturating_sub(self.start)
    }

    /// Whether the window is empty.
    pub fn is_empty(&self) -> bool {
        self.start >= self.end
    }

    /// The absolute row indices in the window.
    pub fn range(&self) -> std::ops::Range<usize> {
        self.start..self.end
    }
}

/// The scroll offset where the first task row starts.
///
/// The header is sticky inside the scrollport, so the virtualizer's content begins after the
/// `GRID_HEADER_PADDING_PX + GRID_HEADER_HEIGHT_PX` header (`GANTT_ROW_OFFSET_PX` when the grid
/// shares the Gantt scroll container).
pub fn header_offset(shared_scroll: bool) -> f64 {
    if shared_scroll {
        super::constants::GANTT_ROW_OFFSET_PX
    } else {
        GRID_HEADER_PADDING_PX + GRID_HEADER_HEIGHT_PX
    }
}

/// Computes the visible row window for the scrollport.
///
/// `scroll_top` is the scroll container's offset; rows start at `header_offset`. The window is
/// clamped to `0..total` and expanded by [`OVERSCAN`] rows on both sides, exactly like the
/// virtualizer's `overscan`.
pub fn visible_window(
    total: usize,
    scroll_top: f64,
    client_height: f64,
    shared_scroll: bool,
) -> VirtualWindow {
    if total == 0 {
        return VirtualWindow { start: 0, end: 0 };
    }
    let header = header_offset(shared_scroll);
    let top = (scroll_top - header).max(0.0);
    let first = (top / ROW_HEIGHT).floor() as usize;
    let visible = ((client_height.max(0.0)) / ROW_HEIGHT).ceil() as usize;
    let start = first.saturating_sub(OVERSCAN).min(total);
    let end = first
        .saturating_add(visible)
        .saturating_add(OVERSCAN)
        .min(total);
    VirtualWindow { start, end }
}

/// The scroll offset that centers `index`, the virtualizer's `scrollToIndex(align: "center")`.
pub fn center_offset(index: usize, client_height: f64, shared_scroll: bool) -> f64 {
    let header = header_offset(shared_scroll);
    let row_top = header + index as f64 * ROW_HEIGHT;
    (row_top - client_height / 2.0 + ROW_HEIGHT / 2.0).max(0.0)
}

/// Whether the row at `index` is inside the current scrollport (no overscan).
pub fn row_is_visible(
    index: usize,
    scroll_top: f64,
    client_height: f64,
    shared_scroll: bool,
) -> bool {
    let header = header_offset(shared_scroll);
    let row_top = header + index as f64 * ROW_HEIGHT;
    row_top + ROW_HEIGHT > scroll_top && row_top < scroll_top + client_height
}

/// Total height of the rows, `count * ROW_HEIGHT`.
pub fn total_height(count: usize) -> f64 {
    count as f64 * ROW_HEIGHT
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zero_rows_render_nothing() {
        assert_eq!(
            visible_window(0, 0.0, 500.0, false),
            VirtualWindow { start: 0, end: 0 }
        );
    }

    #[test]
    fn first_window_starts_at_zero_and_includes_the_overscan() {
        // Header 116 px; 300 px viewport shows 15 rows, plus 15 + 5 overscan at the bottom.
        let window = visible_window(1000, 0.0, 300.0, false);
        assert_eq!(window.start, 0);
        assert_eq!(window.end, 20);
    }

    #[test]
    fn scrolling_past_the_header_moves_the_window() {
        // scrollTop 516 = header 116 + row 20; the first visible row is 20.
        let window = visible_window(1000, 516.0, 200.0, false);
        assert_eq!(window.start, 15);
        assert_eq!(window.end, 35);
    }

    #[test]
    fn window_is_clamped_to_the_row_count() {
        let window = visible_window(10, 10_000.0, 500.0, false);
        assert_eq!(window.start, 10);
        assert_eq!(window.end, 10);
        assert!(window.is_empty());
    }

    #[test]
    fn shared_scroll_uses_the_gantt_header_offset() {
        // Both layouts put the first row at the same offset; only the scroll owner differs.
        assert_eq!(header_offset(false), header_offset(true));
        let grid = visible_window(100, 316.0, 200.0, false);
        let shared = visible_window(100, 316.0, 200.0, true);
        assert_eq!(grid.start, 5);
        assert_eq!(shared.start, 5);
    }

    #[test]
    fn centering_matches_the_row_start() {
        assert_eq!(
            center_offset(10, 200.0, false),
            116.0 + 10.0 * 20.0 - 100.0 + 10.0
        );
    }

    #[test]
    fn visibility_excludes_the_header_and_respects_the_folds() {
        assert!(!row_is_visible(0, 0.0, 100.0, false));
        assert!(row_is_visible(5, 216.0, 100.0, false));
        assert!(!row_is_visible(5, 316.0, 100.0, false));
    }

    #[test]
    fn total_height_is_fixed_per_row() {
        assert_eq!(total_height(3), 60.0);
    }
}
