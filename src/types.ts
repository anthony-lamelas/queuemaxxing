/** Ordering strategy applied to messages that are ready for delivery. */
export type QueueMode = "fifo" | "lifo";

/**
 * Queue configuration. Fixed at creation time on purpose: a queue's ordering
 * guarantee is part of its contract, so letting a consumer flip FIFO to LIFO
 * per-request would make the guarantee meaningless.
 */
export interface QueueConfig {
  name: string;
  mode: QueueMode;
  /** When true, priority outranks arrival order; `mode` only breaks ties. */
  priorityEnabled: boolean;
  /** Deliveries attempted before a message is moved to the dead-letter queue. */
  maxAttempts: number;
  /** How long delivered (acked) history is retained for replay. */
  retentionMs: number;
  /** Window in which a repeated `dedupKey` collapses into the original message. */
  dedupWindowMs: number;
  /** Default lease duration handed to consumers that don't specify one. */
  visibilityTimeoutMs: number;
}

export const DEFAULT_QUEUE_CONFIG: Omit<QueueConfig, "name" | "mode" | "priorityEnabled"> = {
  maxAttempts: 5,
  retentionMs: 24 * 60 * 60 * 1000,
  dedupWindowMs: 5 * 60 * 1000,
  visibilityTimeoutMs: 30_000,
};

export interface Message {
  id: string;
  queue: string;
  payload: unknown;
  /** Lower number = higher priority. Documented loudly because it trips people up. */
  priority: number;
  /**
   * Durable log sequence number, assigned by the WAL. Doubles as the arrival
   * clock for FIFO/LIFO ordering and as the cursor for replay, which is why
   * there is no separate counter anywhere in this codebase.
   */
  seq: number;
  /** Epoch ms before which the message is invisible to consumers. */
  availableAt: number;
  enqueuedAt: number;
  /** Delivery attempts so far. Drives the dead-letter threshold. */
  attempts: number;
  dedupKey?: string;
  /** Set when this message was produced by replaying an earlier one. */
  replayOf?: string;
}

export interface DeadMessage extends Message {
  diedAt: number;
  reason: string;
}

export interface QueueStats {
  name: string;
  mode: QueueMode;
  priorityEnabled: boolean;
  maxAttempts: number;
  ready: number;
  delayed: number;
  inFlight: number;
  dead: number;
  /** Highest log sequence number written so far — the replay high-water mark. */
  headSeq: number;
}
