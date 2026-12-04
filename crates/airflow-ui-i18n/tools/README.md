# Golden generation

`generate-golden.mjs` is a one-shot generator, not part of the build. It loads
the embedded bundles into upstream i18next 26.5.12 with the options from
`i18n/config.ts`, evaluates the representative cases, and writes
`tests/golden/i18next.json`. The committed golden file keeps `cargo test`
independent of Node and of the upstream checkout.

## Method

1. Install i18next in a scratch directory. The script imports the package named
   by `I18NEXT_ENTRY`, so the repository does not need a `package.json` or
   `node_modules`:

   ```sh
   scratch="$(mktemp -d)"
   cd "$scratch"
   bun add i18next@26.5.12
   ```

2. Run the script with the crate directory as its argument:

   ```sh
   cd crates/airflow-ui-i18n
   I18NEXT_ENTRY="$scratch/node_modules/i18next/dist/esm/i18next.js" \
     bun tools/generate-golden.mjs .
   ```

   The argument can be omitted when the script is run from the crate directory;
   it defaults to the crate root.

3. Review the diff and commit `tests/golden/i18next.json` together with any
   resolver change.

The cases cover plain keys, interpolation, plural counts `0, 1, 2, 3, 5, 11,
21, 101, 1234`, `{{count, number}}` grouping, nested `$t()` (same namespace and
cross-namespace), fallback to `en`, missing keys, and the explicit-`undefined`
counter quirk. Every case runs in all 21 locales. The file also records the
expected `Intl.PluralRules` category and `Intl.NumberFormat` output for the same
locale/count matrix.

`Intl` data comes from the generation runtime; the checked-in results were
produced with a full-ICU runtime whose output matches current Chromium for these
locales and values, which is the browser used by the parity suite.
