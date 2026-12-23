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
    if (left !== right && !(left !== undefined && right !== undefined && oneHourApart(left, right))) {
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

// A grid duration-axis tick of an unfinished run counts from the server clock, so the two
// captures, seconds apart, can floor an hour apart when the value crosses a boundary. Only
// day-granular ticks are tolerated ("342d 10h", "343d" when the renderer drops a zero hour), and
// only by one hour: minutes and seconds stay exact, so a real rounding error still fails.
const DAY_TICK = /^(\d+)d(?: (\d+)h)?$/;

function dayHours(line: string): number | null {
  const match = DAY_TICK.exec(line);
  return match === null ? null : Number(match[1]) * 24 + Number(match[2] ?? 0);
}

function oneHourApart(left: string, right: string): boolean {
  const a = dayHours(left);
  const b = dayHours(right);
  return a !== null && b !== null && Math.abs(a - b) <= 1;
}

export function formatTextDiff(diff: TextDiff): string {
  return `body text differs at line ${diff.line} (react has ${diff.reactLines} lines, rust has ${diff.rustLines}):
  react: ${JSON.stringify(diff.react)}
  rust:  ${JSON.stringify(diff.rust)}`;
}
