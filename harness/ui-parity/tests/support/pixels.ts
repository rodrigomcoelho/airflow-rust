// Screenshot comparison. Chromium only, same machine for both captures: the fixture removes data
// drift, and comparing React and Rust in one run avoids arch-specific golden PNGs entirely.
import pixelmatch from "pixelmatch";
import pngjs from "pngjs";

const { PNG } = pngjs;

export interface PixelOptions {
  threshold?: number;
  maxDiffPixelRatio?: number;
}

export interface PixelResult {
  width: number;
  height: number;
  diffPixels: number;
  totalPixels: number;
  ratio: number;
  mismatch: boolean;
  reason?: string;
  diffPng?: Buffer;
}

export function comparePngs(react: Buffer, rust: Buffer, options: PixelOptions = {}): PixelResult {
  const threshold = options.threshold ?? 0.1;
  const ratioLimit = options.maxDiffPixelRatio ?? 0.001;
  const left = PNG.sync.read(react);
  const right = PNG.sync.read(rust);

  if (left.width !== right.width || left.height !== right.height) {
    return {
      width: left.width,
      height: left.height,
      diffPixels: left.width * left.height,
      totalPixels: left.width * left.height,
      ratio: 1,
      mismatch: true,
      reason: `image size differs: ${left.width}x${left.height} vs ${right.width}x${right.height}`,
    };
  }

  const diff = Buffer.alloc(left.data.length);
  const diffPixels = pixelmatch(left.data, right.data, diff, left.width, left.height, {
    threshold,
    includeAA: false,
    alpha: 0.1,
    diffMask: false,
  });
  const totalPixels = left.width * left.height;
  const ratio = totalPixels === 0 ? 0 : diffPixels / totalPixels;
  const diffImage = new PNG({ width: left.width, height: left.height });
  diffImage.data = diff;

  return {
    width: left.width,
    height: left.height,
    diffPixels,
    totalPixels,
    ratio,
    mismatch: ratio > ratioLimit,
    diffPng: PNG.sync.write(diffImage),
  };
}

export function formatPixelResult(result: PixelResult, maxDiffPixelRatio = 0.001): string {
  if (result.reason) {
    return result.reason;
  }
  return `${result.diffPixels}/${result.totalPixels} pixels differ (${(result.ratio * 100).toFixed(4)}%), budget ${(maxDiffPixelRatio * 100).toFixed(3)}%`;
}
