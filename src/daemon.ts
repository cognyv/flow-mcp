import { spawn } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, unlinkSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { HOME_DIR } from "./chrome.js";
import { PORT, SERVER_VERSION, TOKEN_FILE } from "./server.js";

export type DaemonState = "ready" | "external";

export interface HealthInfo {
  name?: string;
  version?: string;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const STALE_LOCK_MS = 15_000;

/**
 * Compares dotted numeric version strings (e.g. "0.2.0" vs "0.1.0").
 * Unversioned legacy daemons (`undefined`) are treated as "0.0.0".
 */
export function compareVersions(a?: string, b?: string): number {
  const parse = (v?: string) =>
    (v ?? "0.0.0")
      .split("-")[0]
      .split(".")
      .map((n) => Number.parseInt(n, 10) || 0);
  const pa = parse(a);
  const pb = parse(b);
  const len = Math.max(pa.length, pb.length, 3);
  for (let i = 0; i < len; i++) {
    const diff = (pa[i] ?? 0) - (pb[i] ?? 0);
    if (diff !== 0) return diff > 0 ? 1 : -1;
  }
  return 0;
}

export async function probeHealth(timeoutMs = 1500): Promise<HealthInfo | null> {
  try {
    const res = await fetch(`http://127.0.0.1:${PORT}/api/health`, { signal: AbortSignal.timeout(timeoutMs) });
    if (!res.ok) return null;
    const data = (await res.json()) as HealthInfo;
    return data && typeof data === "object" ? data : null;
  } catch {
    return null;
  }
}

/**
 * Returns true for TCP/socket transport errors raised before an HTTP response arrives,
 * so callers can safely respawn the daemon and retry without duplicating submitted jobs.
 */
export function isConnectionError(err: unknown): boolean {
  if (!(err instanceof Error)) return false;
  const causeCode = (err as { cause?: { code?: string } }).cause?.code ?? "";
  const msg = err.message;
  return (
    /ECONNREFUSED|ECONNRESET|EPIPE|EHOSTUNREACH|socket hang up/i.test(causeCode) ||
    /fetch failed|ECONNREFUSED|ECONNRESET|socket hang up/i.test(msg)
  );
}

function isPidAlive(pid: number): boolean {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return (err as { code?: string }).code === "EPERM";
  }
}

async function acquireLock(lockPath: string): Promise<() => void> {
  mkdirSync(HOME_DIR, { recursive: true });
  const deadline = Date.now() + STALE_LOCK_MS;
  for (;;) {
    try {
      writeFileSync(lockPath, JSON.stringify({ pid: process.pid, startedAt: Date.now() }), { flag: "wx" });
      return () => {
        try {
          unlinkSync(lockPath);
        } catch {
          // ignore
        }
      };
    } catch (err) {
      if ((err as { code?: string }).code !== "EEXIST") throw err;
      try {
        const raw = JSON.parse(readFileSync(lockPath, "utf8")) as { pid?: number; startedAt?: number };
        const expired = !raw.startedAt || Date.now() - raw.startedAt > STALE_LOCK_MS;
        const dead = typeof raw.pid === "number" && !isPidAlive(raw.pid);
        if (expired || dead) {
          unlinkSync(lockPath);
          continue;
        }
      } catch {
        try {
          unlinkSync(lockPath);
          continue;
        } catch {
          // another contender deleted or holds it
        }
      }
      if (Date.now() >= deadline) {
        throw new Error(`Timed out waiting for daemon startup lock (${lockPath}).`);
      }
      await sleep(100);
    }
  }
}

async function requestGracefulHandover(remoteVersion?: string): Promise<void> {
  const label = remoteVersion ?? "legacy (unversioned)";
  let token = "";
  try {
    token = readFileSync(TOKEN_FILE, "utf8").trim();
  } catch {
    throw new Error(
      `An older flow-mcp (${label}) is already serving port ${PORT}, and no token was found in ${TOKEN_FILE} to hand over cleanly. Stop the older process so ${SERVER_VERSION} can start.`,
    );
  }

  let res: Response;
  try {
    res = await fetch(`http://127.0.0.1:${PORT}/api/shutdown`, {
      method: "POST",
      headers: { "x-flow-token": token },
      signal: AbortSignal.timeout(3000),
    });
  } catch {
    // Port dropped on its own while we were asking.
    return;
  }

  if (res.status === 409) {
    throw new Error(`An older flow-mcp (${label}) on port ${PORT} has active/queued jobs. Wait for them to finish before switching to ${SERVER_VERSION}.`);
  }
  if (!res.ok) {
    throw new Error(
      `An older flow-mcp (${label}) on port ${PORT} rejected handover (HTTP ${res.status}). Stop that process so ${SERVER_VERSION} can serve port ${PORT}.`,
    );
  }

  // Wait briefly for the previous owner to close its listening socket.
  for (let i = 0; i < 30; i++) {
    if (!(await probeHealth(400))) return;
    await sleep(100);
  }
  throw new Error(`Older flow-mcp (${label}) acknowledged shutdown on port ${PORT} but did not release the socket in time.`);
}

function tokenReady(): boolean {
  try {
    return existsSync(TOKEN_FILE) && readFileSync(TOKEN_FILE, "utf8").trim().length > 0;
  } catch {
    return false;
  }
}

async function spawnDetachedDaemon(): Promise<void> {
  const studioScript = fileURLToPath(new URL("./studio.js", import.meta.url));
  const child = spawn(process.execPath, [studioScript, "--daemon"], {
    detached: true,
    stdio: "ignore",
    windowsHide: true,
    env: process.env,
  });
  child.unref();

  for (let i = 0; i < 60; i++) {
    const health = await probeHealth(500);
    if (health?.name === "flow-mcp" && compareVersions(health.version, SERVER_VERSION) >= 0 && tokenReady()) return;
    if (health && health.name !== "flow-mcp") return;
    await sleep(150);
  }
  throw new Error(`Spawned detached flow-mcp daemon (${studioScript}), but port ${PORT} never answered /api/health.`);
}

let inflight: Promise<DaemonState> | null = null;

/**
 * Ensures an up-to-date detached flow-mcp daemon is serving localhost:PORT.
 * Returns "external" if an unrelated program occupies PORT so the caller can fall back to LocalCore.
 */
export async function ensureDaemon(): Promise<DaemonState> {
  if (inflight) return inflight;
  inflight = (async () => {
    const initial = await probeHealth();
    if (initial) {
      if (initial.name !== "flow-mcp") return "external";
      if (compareVersions(initial.version, SERVER_VERSION) >= 0) return "ready";
    }

    const release = await acquireLock(join(HOME_DIR, `daemon-${PORT}.lock`));
    try {
      const current = await probeHealth();
      if (current) {
        if (current.name !== "flow-mcp") return "external";
        if (compareVersions(current.version, SERVER_VERSION) >= 0) return "ready";
        await requestGracefulHandover(current.version);
      }
      await spawnDetachedDaemon();
      const after = await probeHealth();
      if (after && after.name !== "flow-mcp") return "external";
      return "ready";
    } finally {
      release();
    }
  })();

  try {
    return await inflight;
  } finally {
    inflight = null;
  }
}
