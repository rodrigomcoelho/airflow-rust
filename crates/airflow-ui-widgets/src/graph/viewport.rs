//! Pan/zoom math for the SVG viewport.
//!
//! The viewport is an SVG `viewBox` rectangle; zooming narrows it and panning
//! shifts it. Upstream limits React Flow to `minZoom` 0.01 and `maxZoom` 1.5
//! (`layouts/Details/Graph/Graph.tsx:202-203`).

use super::types::GraphLayout;

/// Minimum zoom relative to the fitted view, matching `minZoom={0.01}`.
pub const MIN_ZOOM: f64 = 0.01;
/// Maximum zoom relative to the fitted view, matching `maxZoom={1.5}`.
pub const MAX_ZOOM: f64 = 1.5;

/// A rectangle in graph coordinates, rendered as the SVG `viewBox`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Viewport {
    /// Left edge.
    pub x: f64,
    /// Top edge.
    pub y: f64,
    /// Width.
    pub width: f64,
    /// Height.
    pub height: f64,
}

impl Viewport {
    /// The fitted viewport: the layout bounds plus `padding` of the root size.
    pub fn fit(layout: &GraphLayout, padding: f64) -> Self {
        let (x, y, width, height) = layout.bounds_with_padding(padding);
        Self {
            x,
            y,
            width: width.max(1.0),
            height: height.max(1.0),
        }
    }

    /// The viewBox attribute value (`x y width height`).
    pub fn view_box(&self) -> String {
        format!("{} {} {} {}", self.x, self.y, self.width, self.height)
    }

    /// Zooms by `factor` around an anchor in element pixels.
    ///
    /// `size` is the rendered SVG size in CSS pixels. When the size is unknown
    /// (SSR or before mount) the viewport centre is used.
    pub fn zoom(
        self,
        layout: &GraphLayout,
        factor: f64,
        anchor: Option<(f64, f64)>,
        size: Option<(f64, f64)>,
    ) -> Self {
        let fit = Self::fit(layout, 0.1);
        let min_width = fit.width / MAX_ZOOM;
        let max_width = fit.width / MIN_ZOOM;
        let target_width = (self.width / factor).clamp(min_width, max_width);
        let scale = target_width / self.width;

        let (anchor_x, anchor_y) = match (anchor, size) {
            (Some((px, py)), Some((width, height))) if width > 0.0 && height > 0.0 => (
                self.x + px / width * self.width,
                self.y + py / height * self.height,
            ),
            _ => (self.x + self.width / 2.0, self.y + self.height / 2.0),
        };

        Self {
            x: anchor_x - (anchor_x - self.x) * scale,
            y: anchor_y - (anchor_y - self.y) * scale,
            width: self.width * scale,
            height: self.height * scale,
        }
    }

    /// Pans by a pointer delta in element pixels.
    pub fn pan(self, dx: f64, dy: f64, size: Option<(f64, f64)>) -> Self {
        let Some((width, height)) = size else {
            return self;
        };
        if width <= 0.0 || height <= 0.0 {
            return self;
        }
        Self {
            x: self.x - dx / width * self.width,
            y: self.y - dy / height * self.height,
            ..self
        }
    }

    /// Centres the viewport on a graph point, keeping the current zoom.
    pub fn centered_on(self, x: f64, y: f64) -> Self {
        Self {
            x: x - self.width / 2.0,
            y: y - self.height / 2.0,
            ..self
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::types::{GraphLayout, LayoutNode};

    fn layout() -> GraphLayout {
        GraphLayout {
            width: 1000.0,
            height: 500.0,
            nodes: vec![LayoutNode {
                id: "a".to_string(),
                x: 400.0,
                y: 200.0,
                width: 100.0,
                height: 80.0,
                ..LayoutNode::default()
            }],
            edges: Vec::new(),
        }
    }

    #[test]
    fn fit_adds_ten_percent_padding() {
        let viewport = Viewport::fit(&layout(), 0.1);
        assert_eq!(
            viewport,
            Viewport {
                x: -100.0,
                y: -50.0,
                width: 1200.0,
                height: 600.0,
            }
        );
    }

    #[test]
    fn zoom_around_an_anchor_keeps_that_point_fixed() {
        let layout = layout();
        let viewport = Viewport::fit(&layout, 0.1);
        let zoomed = viewport.zoom(&layout, 1.5, Some((600.0, 300.0)), Some((1200.0, 600.0)));

        // The anchor is the viewport centre, so the centre stays put.
        assert!((zoomed.x + zoomed.width / 2.0 - 500.0).abs() < f64::EPSILON);
        assert!((zoomed.y + zoomed.height / 2.0 - 250.0).abs() < f64::EPSILON);
        assert!((zoomed.width - 800.0).abs() < f64::EPSILON);
    }

    #[test]
    fn zoom_is_clamped() {
        let layout = layout();
        let fit = Viewport::fit(&layout, 0.1);
        let far_in = fit.zoom(&layout, 100.0, None, None);
        let far_out = fit.zoom(&layout, 0.001, None, None);
        assert!((far_in.width - fit.width / MAX_ZOOM).abs() < f64::EPSILON);
        assert!((far_out.width - fit.width / MIN_ZOOM).abs() < f64::EPSILON);
    }

    #[test]
    fn pan_moves_by_the_pointer_delta_in_graph_units() {
        let viewport = Viewport {
            x: 0.0,
            y: 0.0,
            width: 1000.0,
            height: 500.0,
        };
        let panned = viewport.pan(100.0, 50.0, Some((500.0, 250.0)));
        assert_eq!(
            panned,
            Viewport {
                x: -200.0,
                y: -100.0,
                width: 1000.0,
                height: 500.0,
            }
        );
    }

    #[test]
    fn pan_without_a_measured_size_is_a_no_op() {
        let viewport = Viewport {
            x: 0.0,
            y: 0.0,
            width: 1000.0,
            height: 500.0,
        };
        assert_eq!(viewport.pan(10.0, 10.0, None), viewport);
    }
}
