// The CI gate reads the merged manifest so a unit only adds `routes/<unit>.json`.
import { loadManifest } from "../tests/support/manifest.ts";

process.stdout.write(String(loadManifest().routes.length));
