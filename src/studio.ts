#!/usr/bin/env node
// Standalone Studio & detached background daemon. Runs without needing a harness stdio process to own port 8787.
import { LocalCore } from "./core.js";
import { openUrl } from "./platform.js";
import { PORT, startServer } from "./server.js";

const daemonMode = process.argv.includes("--daemon") || process.argv.includes("--no-open");

const role = await startServer(new LocalCore());
const url = `http://127.0.0.1:${PORT}`;
if (role === "none") {
  console.error(`Port ${PORT} is used by another program. Set FLOW_MCP_PORT to a free port.`);
  process.exit(1);
}

if (!daemonMode) {
  console.log(role === "owner" ? `Flow Studio running at ${url} (Ctrl+C to stop)` : `Flow Studio is already served by flow-mcp at ${url}`);
  openUrl(url);
}

if (role === "client") process.exit(0);
