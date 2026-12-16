//! Pan/zoom math for the SVG viewport.
//!
//! The viewport is an SVG `viewBox` rectangle; zooming narrows it and panning
//! shifts it. Once the canvas is measured the rectangle keeps its aspect ratio, so the zoom is
//! `canvas width / viewBox width`, the scale React Flow puts in its transform.

use super::types::GraphLayout;

/// The Dag graph's minimum zoom (`Graph.tsx`, `minZoom={0.01}`).
pub const MIN_ZOOM: f64 = 0.01;
/// The asset graph's minimum zoom (`AssetGraph.tsx`, `minZoom={0.25}`).
pub const ASSET_MIN_ZOOM: f64 = 0.25;
/// Both graphs' maximum zoom (`maxZoom={1.5}`).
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

    /// The measured fit: `getViewportForBounds` (`@xyflow/system`) with a numeric `padding`.
    ///
    /// An empty graph keeps React Flow's initial identity transform.
    pub fn fit_in(layout: &GraphLayout, size: (f64, f64), padding: f64, min_zoom: f64) -> Self {
        let (width, height) = size;
        let Some((x, y, bounds_width, bounds_height)) = layout.node_bounds() else {
            return Self {
                x: 0.0,
                y: 0.0,
                width: width.max(1.0),
                height: height.max(1.0),
            };
        };
        // Symmetric padding never needs upstream's offset correction: the graph is centred.
        let inner = |side: f64| side - 2.0 * ((side - side / (1.0 + padding)) * 0.5).floor();
        let zoom = (inner(width) / bounds_width.max(1.0))
            .min(inner(height) / bounds_height.max(1.0))
            .clamp(min_zoom, MAX_ZOOM);
        Self {
            x: 0.0,
            y: 0.0,
            width: width.max(1.0) / zoom,
            height: height.max(1.0) / zoom,
        }
        .centered_on(x + bounds_width / 2.0, y + bounds_height / 2.0)
    }

    /// The zoom for a canvas `width` pixels wide.
    pub fn zoom_level(&self, width: f64) -> f64 {
        width / self.width
    }

    /// Follows a canvas resize: React Flow keeps its transform, so the origin and zoom stay.
    pub fn resized(self, from: (f64, f64), to: (f64, f64)) -> Self {
        Self {
            width: (self.width * to.0 / from.0).max(1.0),
            height: (self.height * to.1 / from.1).max(1.0),
            ..self
        }
    }

    /// Zooms by `factor` around an anchor in element pixels, the canvas centre by default.
    ///
    /// `size` is the rendered canvas size in CSS pixels.
    pub fn zoom(
        self,
        factor: f64,
        anchor: Option<(f64, f64)>,
        size: (f64, f64),
        min_zoom: f64,
    ) -> Self {
        let (width, height) = size;
        if width <= 0.0 || height <= 0.0 {
            return self;
        }
        let zoom = self.zoom_level(width);
        let scale = zoom / (zoom * factor).clamp(min_zoom, MAX_ZOOM);
        let (px, py) = anchor.unwrap_or((width / 2.0, height / 2.0));
        let anchor_x = self.x + px / width * self.width;
        let anchor_y = self.y + py / height * self.height;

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

    /// The canvas of the 1440x900 asset page, rounded like `offsetWidth`.
    const CANVAS: (f64, f64) = (940.0, 807.0);

    fn node(x: f64, y: f64, width: f64, height: f64) -> LayoutNode {
        LayoutNode {
            x,
            y,
            width,
            height,
            ..LayoutNode::default()
        }
    }

    /// `translate(x, y)` and the scale, as React Flow writes them.
    fn transform(viewport: Viewport) -> (f64, f64, f64) {
        let zoom = viewport.zoom_level(CANVAS.0);
        (-viewport.x * zoom, -viewport.y * zoom, zoom)
    }

    fn assert_close(actual: (f64, f64, f64), expected: (f64, f64, f64)) {
        let close = |a: f64, b: f64| (a - b).abs() < 0.01;
        assert!(
            close(actual.0, expected.0)
                && close(actual.1, expected.1)
                && close(actual.2, expected.2),
            "{actual:?} != {expected:?}"
        );
    }

    #[test]
    fn a_small_graph_stops_at_the_maximum_zoom() {
        // Recorded from the 3.4.0 asset page: `translate(98.75px, 250.5px) scale(1.5)`.
        let layout = GraphLayout {
            nodes: vec![
                node(12.0, 62.0, 216.0, 80.0),
                node(248.0, 112.0, 235.1211395263672, 80.0),
                node(248.0, 12.0, 216.0, 80.0),
            ],
            ..GraphLayout::default()
        };
        let fitted = Viewport::fit_in(&layout, CANVAS, 0.1, ASSET_MIN_ZOOM);
        assert_close(transform(fitted), (98.75, 250.5, 1.5));
    }

    #[test]
    fn a_wide_graph_fits_inside_the_pixel_padding() {
        // `getViewportForBounds`: padding floor(42.7) = 42 px a side, zoom (940 - 84) / 2000.
        let layout = GraphLayout {
            nodes: vec![node(0.0, 0.0, 2000.0, 100.0)],
            ..GraphLayout::default()
        };
        let fitted = Viewport::fit_in(&layout, CANVAS, 0.1, ASSET_MIN_ZOOM);
        assert_close(transform(fitted), (42.0, 382.1, 0.428));
    }

    #[test]
    fn an_empty_graph_keeps_the_identity_transform() {
        let fitted = Viewport::fit_in(&GraphLayout::default(), CANVAS, 0.1, ASSET_MIN_ZOOM);
        assert_close(transform(fitted), (0.0, 0.0, 1.0));
    }

    #[test]
    fn resizing_the_canvas_keeps_the_transform() {
        let viewport = Viewport::fit_in(&layout(), (800.0, 400.0), 0.1, MIN_ZOOM);
        let resized = viewport.resized((800.0, 400.0), (400.0, 600.0));
        assert_eq!((resized.x, resized.y), (viewport.x, viewport.y));
        assert!((resized.zoom_level(400.0) - viewport.zoom_level(800.0)).abs() < 1e-9);
    }

    #[test]
    fn zoom_around_an_anchor_keeps_that_point_fixed() {
        let viewport = Viewport {
            x: -100.0,
            y: -50.0,
            width: 1200.0,
            height: 600.0,
        };
        let zoomed = viewport.zoom(1.25, Some((300.0, 150.0)), (1200.0, 600.0), MIN_ZOOM);

        assert!((zoomed.x + 0.25 * zoomed.width - 200.0).abs() < 1e-9);
        assert!((zoomed.y + 0.25 * zoomed.height - 100.0).abs() < 1e-9);
        assert!((zoomed.width - 960.0).abs() < 1e-9);
    }

    #[test]
    fn zoom_is_clamped() {
        let size = (1000.0, 500.0);
        let viewport = Viewport {
            x: 0.0,
            y: 0.0,
            width: 1000.0,
            height: 500.0,
        };
        let level = |factor, min| viewport.zoom(factor, None, size, min).zoom_level(size.0);
        assert!((level(100.0, MIN_ZOOM) - MAX_ZOOM).abs() < 1e-9);
        assert!((level(0.001, MIN_ZOOM) - MIN_ZOOM).abs() < 1e-9);
        assert!((level(0.001, ASSET_MIN_ZOOM) - ASSET_MIN_ZOOM).abs() < 1e-9);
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
