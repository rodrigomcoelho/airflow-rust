# plugin-host — the React island

The only JavaScript in the Rust UI. It mounts Airflow 3.4.0 `react_apps` and React `ui_actions`
inside Dioxus pages, using the React 19 / Chakra 3.37 / Emotion 11 versions pinned in
`package.json` (the same versions as `airflow-core/src/airflow/ui/package.json` at 3.4.0). See
`docs/DECISIONS.md` ADR-110 and `docs/research/ui-plugins-and-ui-switch.md` §3.2/§3.7.

The Rust side lives in `crates/airflow-ui/src/plugins/`. It reserves an empty slot per plugin and
calls this module through `/static/rust-ui/plugin-host/plugin-host.js`:

```ts
mountView(element, { bundleUrl, name, destination, props, theme })
unmount(id)
openAction({ id, bundleUrl, name, props, theme, trigger })
closeAction(id)
```

## Build

Node.js 22+:

```sh
cd crates/airflow-ui/plugin-host
npm install

# Write straight into the Dioxus dist the api-server serves at /static/rust-ui/:
PLUGIN_HOST_OUT_DIR="$DIOXUS_PUBLIC_PATH/plugin-host" npm run build

# Or build locally and copy it yourself:
npm run build      # -> dist/plugin-host.js
npm run check      # tsc --noEmit
```

`DIOXUS_PUBLIC_PATH` (`/opt/airflow/ui-rust` in the image) is what the api-server serves there.
`RUST_UI_DIST` is the React UI. The image does not build the island yet. The island is published as one ES module with no runtime imports; the
whole dependency set is bundled, so the page does not need React or Chakra.

This package is deliberately **not** wired into the Rust CI: it needs Node and a `node_modules`
tree, while the rest of the repository is pure Rust. Rebuild it when the pinned versions or
`src/theme.ts` change, and bump the pins together with the upstream UI version (ADR-113).

`src/theme.ts` and the component load/`globalThis` logic are ports of
`airflow-core/src/airflow/ui/src/{theme.ts,main.tsx,pages/ReactPlugin.tsx}` (Apache-2.0, headers
kept).
