import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";

// The api-server serves `RUST_UI_DIST` under `/static/rust-ui/`, so the island must land in
// `<dist>/plugin-host/plugin-host.js`. `PLUGIN_HOST_OUT_DIR` lets the build write there directly:
//
//   PLUGIN_HOST_OUT_DIR="$RUST_UI_DIST/plugin-host" npm run build
//
// Everything is bundled: the island cannot rely on the Dioxus page having React or Chakra, and
// plugin bundles externalise those modules to the globals it publishes.
export default defineConfig({
  plugins: [react()],
  build: {
    target: "es2022",
    outDir: process.env.PLUGIN_HOST_OUT_DIR ?? "dist",
    emptyOutDir: true,
    sourcemap: false,
    lib: {
      entry: "src/main.tsx",
      formats: ["es"],
      fileName: () => "plugin-host.js",
    },
  },
});
