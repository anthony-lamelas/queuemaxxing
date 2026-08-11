import express, { NextFunction, Request, Response } from "express";
import * as path from "path";
import { QueueExistsError, QueueManager } from "./manager";
import { Queue } from "./queue";

const PORT = Number(process.env.PORT ?? 4000);
const DATA_DIR = process.env.DATA_DIR ?? path.join(process.cwd(), "data");

/** Wraps async handlers so a rejected promise becomes a 500 instead of a hang. */
const wrap =
  (fn: (req: Request, res: Response) => Promise<unknown>) =>
  (req: Request, res: Response, next: NextFunction) => {
    fn(req, res).catch(next);
  };

export async function createServer(dataDir = DATA_DIR) {
  const manager = await QueueManager.open(dataDir);
  const app = express();
  app.use(express.json({ limit: "1mb" }));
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
    const limit = Math.min(Number(req.query.limit ?? 25), 200);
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

      const { payload, priority, delayMs, dedupKey } = req.body ?? {};
      const { message, deduplicated } = await queue.enqueue(payload, { priority, delayMs, dedupKey });
      // 200 rather than 201 on a dedup hit: nothing new was created.
      res.status(deduplicated ? 200 : 201).json({ ...message, deduplicated });
    }),
  );

  app.post(
    "/queues/:name/messages/next",
    wrap(async (req, res) => {
      const queue = required(req, res);
      if (!queue) return;

      const waitMs = Math.min(Number(req.body?.waitMs ?? 0), 20_000);
      const message = await queue.dequeue({
        visibilityTimeoutMs: req.body?.visibilityTimeoutMs,
        waitMs,
      });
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
      const fromSeq = Number(req.body?.fromSeq ?? 0);
      const toSeq = req.body?.toSeq !== undefined ? Number(req.body.toSeq) : undefined;
      const limit = Math.min(Number(req.body?.limit ?? 1000), 10_000);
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
    console.error(err);
    res.status(500).json({ error: err.message });
  });

  return { app, manager };
}

if (require.main === module) {
  createServer()
    .then(({ app, manager }) => {
      const server = app.listen(PORT, () => {
        console.log(`queuemaxxing listening on http://localhost:${PORT}  (data: ${DATA_DIR})`);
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
