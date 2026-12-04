# Airflow 3.4.0 Chakra token tables

Values emitted by `@chakra-ui/react@3.37.0` with the Airflow 3.4.0 `theme.ts`, measured 2026-12-04.
Companion to [`ui-visual-parity.md`](ui-visual-parity.md); the light/dark values come from the real
theme, not from Chakra defaults.

### Brand and gray ramps

| Step | brand (oklch) | brand hex | gray (oklch) | gray hex |
|---|---|---|---|---|
| 50 | `oklch(0.98 0.006 248.717)` | `#f5f9fc` | `oklch(0.985 0.004 253)` | `#f8fafd` |
| 100 | `oklch(0.962 0.012 249.460)` | `#edf3fa` | `oklch(0.955 0.006 253)` | `#edf0f4` |
| 200 | `oklch(0.923 0.023 255.082)` | `#dce7f5` | `oklch(0.915 0.01 253)` | `#dee3ea` |
| 300 | `oklch(0.865 0.039 252.420)` | `#c1d5ec` | `oklch(0.85 0.016 253)` | `#c7cfd8` |
| 400 | `oklch(0.705 0.066 256.378)` | `#85a2c9` | `oklch(0.75 0.025 252)` | `#a3afbe` |
| 500 | `oklch(0.575 0.08 257.759)` | `#5b7aa8` | `oklch(0.63 0.042 252)` | `#778ba2` |
| 600 | `oklch(0.469 0.084 257.657)` | `#3c5b89` | `oklch(0.45 0.055 251)` | `#3e5873` |
| 700 | `oklch(0.399 0.084 257.850)` | `#294874` | `oklch(0.35 0.045 251)` | `#293c51` |
| 800 | `oklch(0.324 0.072 260.329)` | `#1d3358` | `oklch(0.28 0.035 251)` | `#1c2a3a` |
| 900 | `oklch(0.259 0.062 265.566)` | `#152242` | `oklch(0.18 0.03 251)` | `#07121e` |
| 950 | `oklch(0.179 0.05 265.487)` | `#071027` | `oklch(0.11 0.025 251)` | `#01050c` |

### Task/run state semantic tokens

| Token | Palette | `solid` = palette.600 | `fg` light / dark | `subtle` light / dark | `emphasized` light / dark |
|---|---|---|---|---|---|
| `active` | `blue` | `blue.600` `#155dfc` | `blue.800` / `blue.200` | `blue.100` / `blue.900` | `blue.300` / `blue.700` |
| `success` | `green` | `green.600` `#007600` | `green.800` / `green.200` | `green.100` / `green.900` | `green.300` / `green.700` |
| `failed` | `red` | `red.600` `#e7000b` | `red.800` / `red.200` | `red.100` / `red.900` | `red.300` / `red.700` |
| `queued` | `stone` | `stone.600` `#57534d` | `stone.800` / `stone.200` | `stone.100` / `stone.900` | `stone.300` / `stone.700` |
| `skipped` | `pink` | `pink.600` `#e60076` | `pink.800` / `pink.200` | `pink.100` / `pink.900` | `pink.300` / `pink.700` |
| `up_for_reschedule` | `sky` | `sky.600` `#0084d1` | `sky.800` / `sky.200` | `sky.100` / `sky.900` | `sky.300` / `sky.700` |
| `up_for_retry` | `yellow` | `yellow.600` `#d08700` | `yellow.800` / `yellow.200` | `yellow.100` / `yellow.900` | `yellow.300` / `yellow.700` |
| `upstream_failed` | `amber` | `amber.600` `#e17100` | `amber.800` / `amber.200` | `amber.100` / `amber.900` | `amber.300` / `amber.700` |
| `running` | `cyan` | `cyan.600` `#0092b8` | `cyan.800` / `cyan.200` | `cyan.100` / `cyan.900` | `cyan.300` / `cyan.700` |
| `restarting` | `violet` | `violet.600` `#7f22fe` | `violet.800` / `violet.200` | `violet.100` / `violet.900` | `violet.300` / `violet.700` |
| `deferred` | `purple` | `purple.600` `#9810fa` | `purple.800` / `purple.200` | `purple.100` / `purple.900` | `purple.300` / `purple.700` |
| `awaiting_input` | `orange` | `orange.600` `#d93f0a` | `orange.800` / `orange.200` | `orange.100` / `orange.900` | `orange.300` / `orange.700` |
| `scheduled` | `zinc` | `zinc.600` `#52525c` | `zinc.800` / `zinc.200` | `zinc.100` / `zinc.900` | `zinc.300` / `zinc.700` |
| `none` | `gray` | `gray.600` `#3e5873` | `gray.800` / `gray.200` | `gray.100` / `gray.900` | `gray.300` / `gray.700` |
| `no_status` | `gray` | `gray.600` `#3e5873` | `gray.800` / `gray.200` | `gray.100` / `gray.900` | `gray.300` / `gray.700` |
| `removed` | `slate` | `slate.600` `#45556c` | `slate.800` / `slate.200` | `slate.100` / `slate.900` | `slate.300` / `slate.700` |
| `brand` | `brand` | `brand.600` `#3c5b89` | `brand.800` / `brand.200` | `brand.100` / `brand.900` | `brand.300` / `brand.700` |
| `danger` | `red` | `red.600` `#e7000b` | `red.800` / `red.200` | `red.100` / `red.900` | `red.300` / `red.700` |
| `info` | `blue` | `blue.600` `#155dfc` | `blue.800` / `blue.200` | `blue.100` / `blue.900` | `blue.300` / `blue.700` |
| `warning` | `amber` | `amber.600` `#e17100` | `amber.800` / `amber.200` | `amber.100` / `amber.900` | `amber.300` / `amber.700` |
| `error` | `red` | `red.600` `#e7000b` | `red.800` / `red.200` | `red.100` / `red.900` | `red.300` / `red.700` |

### Generic semantic colors

| CSS variable | Light | Dark |
|---|---|---|
| `--chakra-colors-bg` | `white` | `black` |
| `--chakra-colors-bg-subtle` | `gray.50` `#f8fafd` | `gray.950` `#01050c` |
| `--chakra-colors-bg-muted` | `gray.100` `#edf0f4` | `gray.900` `#07121e` |
| `--chakra-colors-bg-emphasized` | `gray.200` `#dee3ea` | `gray.800` `#1c2a3a` |
| `--chakra-colors-bg-inverted` | `black` | `white` |
| `--chakra-colors-bg-panel` | `white` | `gray.950` `#01050c` |
| `--chakra-colors-bg-error` | `red.50` `#fef2f2` | `red.950` `#460809` |
| `--chakra-colors-bg-warning` | `orange.50` `#fdf9ef` | `orange.950` `#401b00` |
| `--chakra-colors-bg-success` | `green.50` `#f0fdf4` | `green.950` `#032e15` |
| `--chakra-colors-bg-info` | `blue.50` `#eff6ff` | `blue.950` `#162456` |
| `--chakra-colors-fg` | `black` | `gray.50` `#f8fafd` |
| `--chakra-colors-fg-muted` | `gray.600` `#3e5873` | `gray.400` `#a3afbe` |
| `--chakra-colors-fg-subtle` | `gray.400` `#a3afbe` | `gray.500` `#778ba2` |
| `--chakra-colors-fg-inverted` | `gray.50` `#f8fafd` | `black` |
| `--chakra-colors-fg-error` | `red.500` `#fb2c36` | `red.400` `#ff6467` |
| `--chakra-colors-fg-warning` | `orange.600` `#d93f0a` | `orange.300` `#fcc673` |
| `--chakra-colors-fg-success` | `green.600` `#007600` | `green.300` `#2ecd74` |
| `--chakra-colors-fg-info` | `blue.600` `#155dfc` | `blue.300` `#8ec5ff` |
| `--chakra-colors-border` | `gray.200` `#dee3ea` | `gray.800` `#1c2a3a` |
| `--chakra-colors-border-muted` | `gray.100` `#edf0f4` | `gray.900` `#07121e` |
| `--chakra-colors-border-subtle` | `gray.50` `#f8fafd` | `gray.950` `#01050c` |
| `--chakra-colors-border-emphasized` | `gray.300` `#c7cfd8` | `gray.700` `#293c51` |
| `--chakra-colors-border-inverted` | `gray.800` `#1c2a3a` | `gray.200` `#dee3ea` |
| `--chakra-colors-border-error` | `red.500` `#fb2c36` | `red.400` `#ff6467` |
| `--chakra-colors-border-warning` | `orange.500` `#ea5800` | `orange.400` `#ed9740` |
| `--chakra-colors-border-success` | `green.500` `#008a00` | `green.400` `#00a837` |
| `--chakra-colors-border-info` | `blue.500` `#2b7fff` | `blue.400` `#51a2ff` |

### Spacing

| Token | rem | px |
|---|---|---|
| `0.5` | `0.125rem` | 2px |
| `1` | `0.25rem` | 4px |
| `1.5` | `0.375rem` | 6px |
| `2` | `0.5rem` | 8px |
| `2.5` | `0.625rem` | 10px |
| `3` | `0.75rem` | 12px |
| `3.5` | `0.875rem` | 14px |
| `4` | `1rem` | 16px |
| `4.5` | `1.125rem` | 18px |
| `5` | `1.25rem` | 20px |
| `6` | `1.5rem` | 24px |
| `7` | `1.75rem` | 28px |
| `8` | `2rem` | 32px |
| `9` | `2.25rem` | 36px |
| `10` | `2.5rem` | 40px |
| `11` | `2.75rem` | 44px |
| `12` | `3rem` | 48px |
| `14` | `3.5rem` | 56px |
| `16` | `4rem` | 64px |
| `20` | `5rem` | 80px |
| `24` | `6rem` | 96px |
| `28` | `7rem` | 112px |
| `32` | `8rem` | 128px |
| `36` | `9rem` | 144px |
| `40` | `10rem` | 160px |
| `44` | `11rem` | 176px |
| `48` | `12rem` | 192px |
| `52` | `13rem` | 208px |
| `56` | `14rem` | 224px |
| `60` | `15rem` | 240px |
| `64` | `16rem` | 256px |
| `72` | `18rem` | 288px |
| `80` | `20rem` | 320px |
| `96` | `24rem` | 384px |

### Radii

| Token | Value |
|---|---|
| `none` | `0` |
| `2xs` | `0.0625rem (1px)` |
| `xs` | `0.125rem (2px)` |
| `sm` | `0.25rem (4px)` |
| `md` | `0.375rem (6px)` |
| `lg` | `0.5rem (8px)` |
| `xl` | `0.75rem (12px)` |
| `2xl` | `1rem (16px)` |
| `3xl` | `1.5rem (24px)` |
| `4xl` | `2rem (32px)` |
| `full` | `9999px` |

### Typography

| Token | Value |
|---|---|
| `2xs` | `0.625rem / 10px` |
| `xs` | `0.75rem / 12px` |
| `sm` | `0.875rem / 14px` |
| `md` | `1rem / 16px` |
| `lg` | `1.125rem / 18px` |
| `xl` | `1.25rem / 20px` |
| `2xl` | `1.5rem / 24px` |
| `3xl` | `1.875rem / 30px` |
| `4xl` | `2.25rem / 36px` |
| `5xl` | `3rem / 48px` |
| `6xl` | `3.75rem / 60px` |
| `7xl` | `4.5rem / 72px` |
| `8xl` | `6rem / 96px` |
| `9xl` | `8rem / 128px` |

### Breakpoints, z-index, durations

| Category | Token | Value |
|---|---|---|
| breakpoints | `sm` | `480px` |
| breakpoints | `md` | `768px` |
| breakpoints | `lg` | `1024px` |
| breakpoints | `xl` | `1280px` |
| breakpoints | `2xl` | `1536px` |
| z-index | `hide` | `-1` |
| z-index | `base` | `0` |
| z-index | `docked` | `10` |
| z-index | `dropdown` | `1000` |
| z-index | `sticky` | `1100` |
| z-index | `banner` | `1200` |
| z-index | `overlay` | `1300` |
| z-index | `modal` | `1400` |
| z-index | `popover` | `1500` |
| z-index | `skipNav` | `1600` |
| z-index | `toast` | `1700` |
| z-index | `tooltip` | `1800` |
| z-index | `max` | `2147483647` |
| durations | `fastest` | `50ms` |
| durations | `faster` | `100ms` |
| durations | `fast` | `150ms` |
| durations | `moderate` | `200ms` |
| durations | `slow` | `300ms` |
| durations | `slower` | `400ms` |
| durations | `slowest` | `500ms` |
