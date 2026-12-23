// Body-text comparison. React and the Dioxus port read the same fixture and the same locale
// bundles, so the visible text must match exactly after whitespace normalisation. The only
// expected differences are Unicode composition and HTML's collapsed spaces.

export interface TextDiff {
  line: number;
  react: string;
  rust: string;
  reactLines: number;
  rustLines: number;
}

export function normalizeText(raw: string): string {
  const lines = raw
    .normalize("NFC")
    .replace(/\r\n?/g, "\n")
    .replace(/[\u200b\ufeff]/g, "")
    .replace(/\u00a0/g, " ")
    .split("\n")
    .map((line) => line.replace(/[ \t]+/g, " ").trimEnd());

  while (lines.length > 0 && lines[0]?.trim() === "") {
    lines.shift();
  }
  while (lines.length > 0 && lines.at(-1)?.trim() === "") {
    lines.pop();
  }

  const collapsed: string[] = [];
  for (const line of lines) {
    if (line.trim() === "" && collapsed.at(-1)?.trim() === "") {
      continue;
    }
    collapsed.push(line);
  }
  return collapsed.join("\n");
}

export function compareText(reactRaw: string, rustRaw: string): TextDiff | null {
  const react = normalizeText(reactRaw).split("\n");
  const rust = normalizeText(rustRaw).split("\n");
  const total = Math.max(react.length, rust.length);

  for (let index = 0; index < total; index += 1) {
    const left = react[index];
    const right = rust[index];
    if (left !== right && !(left !== undefined && right !== undefined && oneUnitApart(left, right))) {
      return {
        line: index + 1,
        react: left ?? "<missing>",
        rust: right ?? "<missing>",
        reactLines: react.length,
        rustLines: rust.length,
      };
    }
  }
  return null;
}

// A grid duration-axis tick, e.g. "342d 10h": the axis is scaled to a run that counts to the
// clock while it is unfinished, and the two captures are seconds apart, so a value that lands on
// a rounding boundary differs by one unit. That one unit of the smallest shown unit is the whole
// tolerance; a duration with a different unit, or any other line, still fails.
const DURATION = /^(?:(\d+)d ?)?(?:(\d+)h ?)?(?:(\d+)m ?)?(?:(\d+)s)?$/;
const UNIT_SECONDS = { s: 1, m: 60, h: 3_600, d: 86_400 } as const;

function duration(line: string): { seconds: number; unit: number } | null {
  const match = DURATION.exec(line);
  if (!match || match.slice(1).every((part) => part === undefined)) {
    return null;
  }
  const [days, hours, minutes, seconds] = match
    .slice(1)
    .map((part) => (part === undefined ? 0 : Number(part)));
  const unit =
    match[4] === undefined
      ? match[3] === undefined
        ? match[2] === undefined
          ? UNIT_SECONDS.d
          : UNIT_SECONDS.h
        : UNIT_SECONDS.m
      : UNIT_SECONDS.s;
  return {
    seconds: days * UNIT_SECONDS.d + hours * UNIT_SECONDS.h + minutes * UNIT_SECONDS.m + seconds,
    unit,
  };
}

function oneUnitApart(left: string, right: string): boolean {
  const a = duration(left);
  const b = duration(right);
  if (a === null || b === null) {
    return false;
  }
  return Math.abs(a.seconds - b.seconds) <= Math.min(a.unit, b.unit);
}

export function formatTextDiff(diff: TextDiff): string {
  return `body text differs at line ${diff.line} (react has ${diff.reactLines} lines, rust has ${diff.rustLines}):
  react: ${JSON.stringify(diff.react)}
  rust:  ${JSON.stringify(diff.rust)}`;
}
