import express, { NextFunction, Request, Response } from "express";
import * as path from "path";
import { QueueExistsError, QueueManager } from "./manager";
import { Queue } from "./queue";

const PORT = Number(process.env.PORT ?? 4000);
// Loopback by default; the container image sets HOST=0.0.0.0 so port publishing works.
const HOST = process.env.HOST ?? "127.0.0.1";
const DATA_DIR = process.env.DATA_DIR ?? path.join(process.cwd(), "data");

/** Wraps async handlers so a rejected promise becomes a 500 instead of a hang. */
const wrap =
  (fn: (req: Request, res: Response) => Promise<unknown>) =>
  (req: Request, res: Response, next: NextFunction) => {
    fn(req, res).catch(next);
  };

/** Thrown for malformed request input; the error handler turns it into a 400. */
class BadRequestError extends Error {}

/**
 * Parse an optional numeric input. Absent means `fallback`; anything that is
 * not a finite number is rejected, so NaN can never reach timers or deadlines.
 */
function numberParam(value: unknown, field: string, fallback: number, min: number, max: number): number;
function numberParam(value: unknown, field: string, fallback: undefined, min: number, max: number): number | undefined;
function numberParam(value: unknown, field: string, fallback: number | undefined, min: number, max: number) {
  if (value === undefined || value === null || value === "") return fallback;
  const n = typeof value === "number" ? value : typeof value === "string" ? Number(value) : NaN;
  if (!Number.isFinite(n)) throw new BadRequestError(`${field} must be a finite number`);
  return Math.min(Math.max(n, min), max);
}

export async function createServer(dataDir = DATA_DIR) {
  const manager = await QueueManager.open(dataDir);
  const app = express();
  app.use(express.json({ limit: "1mb" }));

  // Reject cross-site browser requests: a page on another origin must not be
  // able to fire state-changing "simple" requests at a locally running server.
  // Non-browser clients (curl, SDKs) send no Origin header and are unaffected.
  app.use((req, res, next) => {
    const origin = req.headers.origin;
    if (!origin || req.method === "GET" || req.method === "HEAD") return next();
    let originHost: string | undefined;
    try {
      originHost = new URL(origin).host;
    } catch {
      originHost = undefined;
    }
    if (originHost !== req.headers.host) {
      return res.status(403).json({ error: "cross-origin requests are not allowed" });
    }
    next();
  });
  app.use(express.static(path.join(__dirname, "..", "..", "public")));
  app.use(express.static(path.join(__dirname, "..", "public")));

  /** Resolve :name or send 404. */
  const required = (req: Request, res: Response): Queue | undefined => {
    const queue = manager.get(req.params.name);
    if (!queue) {
      res.status(404).json({ error: `queue "${req.params.name}" not found` });
      return undefined;
    }
    return queue;
  };

  // --- queues -----------------------------------------------------------

  app.post(
    "/queues",
    wrap(async (req, res) => {
      try {
        const queue = await manager.create(req.body ?? {});
        res.status(201).json(queue.stats());
      } catch (err) {
        if (err instanceof QueueExistsError) return res.status(409).json({ error: err.message });
        res.status(400).json({ error: (err as Error).message });
      }
    }),
  );

  app.get("/queues", (_req, res) => {
    res.json(manager.list().map((q) => q.stats()));
  });

  app.get("/queues/:name", (req, res) => {
    const queue = required(req, res);
    if (queue) res.json(queue.stats());
  });

  /** Delivery-ordered preview without consuming. Powers the dashboard. */
  app.get("/queues/:name/peek", (req, res) => {
    const queue = required(req, res);
    if (!queue) return;
    const limit = numberParam(req.query.limit, "limit", 25, 0, 200);
    res.json(queue.peek(limit));
  });

  app.delete(
    "/queues/:name",
    wrap(async (req, res) => {
      const deleted = await manager.delete(req.params.name);
      if (!deleted) return res.status(404).json({ error: "queue not found" });
      res.status(204).end();
    }),
  );

  // --- messages ---------------------------------------------------------

  app.post(
    "/queues/:name/messages",
    wrap(async (req, res) => {
      const queue = required(req, res);
      if (!queue) return;

      const body = req.body ?? {};
      const { payload } = body;
      const priority = numberParam(body.priority, "priority", undefined, -Number.MAX_SAFE_INTEGER, Number.MAX_SAFE_INTEGER);
      const delayMs = numberParam(body.delayMs, "delayMs", undefined, 0, Number.MAX_SAFE_INTEGER);
      const dedupKey = body.dedupKey;
      if (dedupKey !== undefined && dedupKey !== null && typeof dedupKey !== "string") {
        throw new BadRequestError("dedupKey must be a string");
      }
      const { message, deduplicated } = await queue.enqueue(payload, {
        priority,
        delayMs,
        dedupKey: dedupKey ?? undefined,
      });
      // 200 rather than 201 on a dedup hit: nothing new was created.
      res.status(deduplicated ? 200 : 201).json({ ...message, deduplicated });
    }),
  );

  app.post(
    "/queues/:name/messages/next",
    wrap(async (req, res) => {
      const queue = required(req, res);
      if (!queue) return;

      const waitMs = numberParam(req.body?.waitMs, "waitMs", 0, 0, 20_000);
      const visibilityTimeoutMs = numberParam(
        req.body?.visibilityTimeoutMs,
        "visibilityTimeoutMs",
        undefined,
        1,
        Number.MAX_SAFE_INTEGER,
      );
      const message = await queue.dequeue({ visibilityTimeoutMs, waitMs });
      if (!message) return res.status(204).end();
      res.json(message);
    }),
  );

  app.post(
    "/queues/:name/messages/:id/ack",
    wrap(async (req, res) => {
      const queue = required(req, res);
      if (!queue) return;
      const ok = await queue.ack(req.params.id);
      if (!ok) return res.status(404).json({ error: "message is not in flight" });
      res.status(204).end();
    }),
  );

  app.post(
    "/queues/:name/messages/:id/nack",
    wrap(async (req, res) => {
      const queue = required(req, res);
      if (!queue) return;
      const ok = await queue.nack(req.params.id);
      if (!ok) return res.status(404).json({ error: "message is not in flight" });
      res.status(204).end();
    }),
  );

  // --- dead letters -----------------------------------------------------

  app.get("/queues/:name/dlq", (req, res) => {
    const queue = required(req, res);
    if (queue) res.json(queue.listDead());
  });

  app.post(
    "/queues/:name/dlq/redrive",
    wrap(async (req, res) => {
      const queue = required(req, res);
      if (!queue) return;
      res.json({ redriven: await queue.redriveDead() });
    }),
  );

  // --- replay -----------------------------------------------------------

  app.post(
    "/queues/:name/replay",
    wrap(async (req, res) => {
      const queue = required(req, res);
      if (!queue) return;
      const fromSeq = numberParam(req.body?.fromSeq, "fromSeq", 0, 0, Number.MAX_SAFE_INTEGER);
      const toSeq = numberParam(req.body?.toSeq, "toSeq", undefined, 0, Number.MAX_SAFE_INTEGER);
      const limit = numberParam(req.body?.limit, "limit", 1000, 0, 10_000);
      const result = await queue.replay(fromSeq, toSeq, limit);
      res.json({ replayed: result.replayed, ids: result.messages.map((m) => m.id) });
    }),
  );

  // --- admin ------------------------------------------------------------

  app.post(
    "/admin/compact",
    wrap(async (_req, res) => {
      res.json(await manager.compactAll());
    }),
  );

  app.get("/health", (_req, res) => res.json({ ok: true }));

  app.use((err: Error, _req: Request, res: Response, _next: NextFunction) => {
    if (err instanceof BadRequestError) return res.status(400).json({ error: err.message });
    console.error(err);
    res.status(500).json({ error: err.message });
  });

  return { app, manager };
}

if (require.main === module) {
  createServer()
    .then(({ app, manager }) => {
      const server = app.listen(PORT, HOST, () => {
        console.log(`queuemaxxing listening on http://${HOST}:${PORT}  (data: ${DATA_DIR})`);
      });

      // Flush and close cleanly so a normal shutdown never leaves a torn log.
      const shutdown = async (signal: string) => {
        console.log(`\n${signal} received, flushing logs...`);
        server.close();
        await manager.closeAll();
        process.exit(0);
      };
      process.on("SIGINT", () => void shutdown("SIGINT"));
      process.on("SIGTERM", () => void shutdown("SIGTERM"));
    })
    .catch((err) => {
      console.error(err);
      process.exit(1);
    });
}
