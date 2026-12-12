import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createAppServer } from "./server.mjs";

const dataDir = mkdtempSync(join(tmpdir(), "tracker-smoke-"));
try {
  createAppServer({ dataDir });
} finally {
  rmSync(dataDir, { recursive: true, force: true });
}
