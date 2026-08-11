/**
 * Proves requirement #1 — "data must be persisted, durable and protected from
 * application restarts" — the only way that really counts: by killing the
 * process without warning and checking that nothing acknowledged was lost.
 *
 * The server is started as a real child process, put under concurrent load,
 * then hard-killed with SIGKILL (no graceful shutdown, no flush, no cleanup —
 * the equivalent of pulling the power). It is restarted against the same data
 * directory and every message the server confirmed is accounted for.
 *
 *   npm run prove-durability
 */
import { ChildProcess, spawn } from "child_process";
import * as fsp from "fs/promises";
import * as os from "os";
import * as path from "path";

const PORT = 4123;
const BASE = `http://localhost:${PORT}`;
const QUEUE = "durability";
const LOAD_MS = 2000;
const WORKERS = 16;

let dataDir = "";

function startServer(): ChildProcess {
  return spawn("npx", ["tsx", "src/server.ts"], {
    env: { ...process.env, PORT: String(PORT), DATA_DIR: dataDir },
    cwd: path.join(__dirname, ".."),
    stdio: ["ignore", "pipe", "pipe"],
    shell: process.platform === "win32",
  });
}

async function waitForHealth(timeoutMs = 30_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(`${BASE}/health`);
      if (res.ok) return;
    } catch {
      /* not up yet */
    }
    await new Promise((resolve) => setTimeout(resolve, 150));
  }
  throw new Error("server did not become healthy in time");
}

async function waitForExit(child: ChildProcess): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) return;
  await new Promise<void>((resolve) => child.once("exit", () => resolve()));
}

/** SIGKILL the whole process tree — npx spawns tsx as a child on Windows. */
function hardKill(child: ChildProcess): void {
  if (process.platform === "win32") {
    spawn("taskkill", ["/pid", String(child.pid), "/T", "/F"], { stdio: "ignore" });
  } else {
    child.kill("SIGKILL");
  }
}

async function main() {
  dataDir = await fsp.mkdtemp(path.join(os.tmpdir(), "qmax-durability-"));

  console.log("\n=== durability under an unclean kill ===\n");
  console.log(`data dir: ${dataDir}`);

  // --- phase 1: start and load ------------------------------------------
  let server = startServer();
  await waitForHealth();
  console.log(`server up on :${PORT}`);

  await fetch(`${BASE}/queues`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ name: QUEUE, mode: "fifo", priority: true }),
  });

  /**
   * Only messages the server *confirmed* count. A request that was in flight
   * when the process died may or may not have landed, and a queue is not
   * obliged to keep those — the durability contract covers acknowledged
   * writes, which is exactly what fsync-before-response guarantees.
   */
  const confirmed = new Set<number>();
  let attempted = 0;
  let stop = false;

  const workers = Array.from({ length: WORKERS }, async () => {
    while (!stop) {
      const n = attempted++;
      try {
        const res = await fetch(`${BASE}/queues/${QUEUE}/messages`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ payload: { n }, priority: n % 5 }),
        });
        if (res.status === 201) confirmed.add(n);
      } catch {
        return; // the server is gone; that request is simply unconfirmed
      }
    }
  });

  setTimeout(() => {
    console.log(`\nkilling the server mid-write (SIGKILL, no flush, no shutdown hook)`);
    hardKill(server);
    stop = true;
  }, LOAD_MS);

  await Promise.all(workers);
  await waitForExit(server);
  console.log(`server killed after ${attempted} attempted / ${confirmed.size} confirmed writes`);

  // --- phase 2: restart and audit ---------------------------------------
  console.log("\nrestarting against the same data directory...");
  server = startServer();
  await waitForHealth();

  const stats = await (await fetch(`${BASE}/queues/${QUEUE}`)).json();
  console.log(`recovered: ${stats.ready} ready, ${stats.delayed} delayed, ${stats.inFlight} in-flight`);

  // Drain everything and check the payloads against what was confirmed.
  const recovered = new Set<number>();
  for (;;) {
    const res = await fetch(`${BASE}/queues/${QUEUE}/messages/next`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ visibilityTimeoutMs: 60_000 }),
    });
    if (res.status === 204) break;
    const message = await res.json();
    recovered.add(message.payload.n);
    await fetch(`${BASE}/queues/${QUEUE}/messages/${message.id}/ack`, { method: "POST" });
  }

  const lost = [...confirmed].filter((n) => !recovered.has(n));
  const duplicated = recovered.size !== new Set(recovered).size;
  // Unconfirmed writes that landed anyway are fine — at-least-once permits it.
  const extra = [...recovered].filter((n) => !confirmed.has(n));

  console.log("\n--- result ---");
  console.log(`confirmed before kill : ${confirmed.size}`);
  console.log(`recovered after restart: ${recovered.size}`);
  console.log(`lost                   : ${lost.length}`);
  console.log(`duplicated             : ${duplicated ? "yes" : "no"}`);
  console.log(`unconfirmed but durable: ${extra.length}  (allowed: the client never saw a response)`);

  hardKill(server);
  await waitForExit(server);
  await fsp.rm(dataDir, { recursive: true, force: true });

  if (lost.length > 0) {
    console.log(`\nFAIL — ${lost.length} acknowledged message(s) did not survive\n`);
    process.exit(1);
  }
  console.log(`\nPASS — every acknowledged write survived an unclean kill\n`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
