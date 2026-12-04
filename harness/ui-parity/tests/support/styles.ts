// Computed-style and geometry comparison for matching elements. Pixel diffs say that something is
// wrong; this says which property, without depending on font rasterization.

export interface ElementRect {
  x: number;
  y: number;
  width: number;
  height: number;
}

export interface ElementStyle {
  rect: ElementRect;
  styles: Record<string, string>;
}

export type StyleSnapshot = Record<string, ElementStyle[]>;

export const STYLE_PROPERTIES = [
  "color",
  "backgroundColor",
  "borderColor",
  "borderWidth",
  "borderStyle",
  "borderRadius",
  "boxShadow",
  "fontFamily",
  "fontSize",
  "fontWeight",
  "fontStyle",
  "lineHeight",
  "letterSpacing",
  "paddingTop",
  "paddingRight",
  "paddingBottom",
  "paddingLeft",
  "marginTop",
  "marginRight",
  "marginBottom",
  "marginLeft",
  "gap",
  "width",
  "height",
  "display",
  "flexDirection",
  "alignItems",
  "justifyContent",
  "position",
  "insetInlineStart",
  "insetInlineEnd",
  "top",
  "right",
  "bottom",
  "left",
  "zIndex",
  "overflow",
  "opacity",
  "transform",
  "textAlign",
  "whiteSpace",
  "direction",
] as const;

// Stable page landmarks compared even where the UI has no test id. Every entry takes the first
// five matches. `table` and its parts catch the Chakra `sm` table defaults, `header` the shell and
// `state-badge` the 24 px badge trap.
export const GENERIC_SELECTORS = [
  "header",
  "nav",
  "main",
  "h1",
  "h2",
  "table",
  "thead",
  "thead th",
  "tbody tr",
  '[data-testid="state-badge"]',
  '[data-testid="page-header"]',
] as const;

const RECT_TOLERANCE = 0.5;
const PX_TOLERANCE = 0.5;
const GEOMETRY_PROPERTIES = new Set([
  "width",
  "height",
  "paddingTop",
  "paddingRight",
  "paddingBottom",
  "paddingLeft",
  "marginTop",
  "marginRight",
  "marginBottom",
  "marginLeft",
  "gap",
  "top",
  "right",
  "bottom",
  "left",
  "insetInlineStart",
  "insetInlineEnd",
  "fontSize",
  "lineHeight",
  "letterSpacing",
]);

export interface StyleMismatch {
  selector: string;
  index: number;
  property: string;
  react: string;
  rust: string;
}

function px(value: string): number | null {
  const match = /^(-?\d+(?:\.\d+)?)px$/.exec(value.trim());
  return match ? Number.parseFloat(match[1] ?? "") : null;
}

function close(left: number, right: number, tolerance: number): boolean {
  return Math.abs(left - right) <= tolerance;
}

function sameStyle(property: string, react: string, rust: string): boolean {
  if (react === rust) {
    return true;
  }
  if (GEOMETRY_PROPERTIES.has(property)) {
    const left = px(react);
    const right = px(rust);
    if (left !== null && right !== null) {
      return close(left, right, PX_TOLERANCE);
    }
  }
  return false;
}

function sameRect(react: ElementRect, rust: ElementRect): string[] {
  const mismatches: string[] = [];
  for (const key of ["x", "y", "width", "height"] as const) {
    if (!close(react[key], rust[key], RECT_TOLERANCE)) {
      mismatches.push(`${key}: ${react[key].toFixed(2)}px != ${rust[key].toFixed(2)}px`);
    }
  }
  return mismatches;
}

export function compareStyles(react: StyleSnapshot, rust: StyleSnapshot): StyleMismatch[] {
  const mismatches: StyleMismatch[] = [];
  const selectors = [...new Set([...Object.keys(react), ...Object.keys(rust)])].sort();

  for (const selector of selectors) {
    const left = react[selector];
    const right = rust[selector];
    if (left === undefined || right === undefined) {
      mismatches.push({
        selector,
        index: 0,
        property: "<present>",
        react: left === undefined ? "<missing>" : `${left.length} elements`,
        rust: right === undefined ? "<missing>" : `${right.length} elements`,
      });
      continue;
    }
    if (left.length !== right.length) {
      mismatches.push({
        selector,
        index: 0,
        property: "<count>",
        react: String(left.length),
        rust: String(right.length),
      });
    }
    const count = Math.min(left.length, right.length);
    for (let index = 0; index < count; index += 1) {
      const leftElement = left[index];
      const rightElement = right[index];
      if (leftElement === undefined || rightElement === undefined) {
        continue;
      }
      for (const geometry of sameRect(leftElement.rect, rightElement.rect)) {
        mismatches.push({ selector, index, property: `<rect.${geometry.split(":")[0]}>`, react: geometry, rust: "" });
      }
      const properties = new Set([...Object.keys(leftElement.styles), ...Object.keys(rightElement.styles)]);
      for (const property of properties) {
        const reactValue = leftElement.styles[property] ?? "<missing>";
        const rustValue = rightElement.styles[property] ?? "<missing>";
        if (!sameStyle(property, reactValue, rustValue)) {
          mismatches.push({ selector, index, property, react: reactValue, rust: rustValue });
        }
      }
    }
  }
  return mismatches;
}

export function formatStyleMismatches(mismatches: StyleMismatch[], limit = 20): string {
  return mismatches
    .slice(0, limit)
    .map((mismatch) => `${mismatch.selector}[${mismatch.index}] ${mismatch.property}: ${mismatch.react} != ${mismatch.rust}`)
    .join("\n");
}
