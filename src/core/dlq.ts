/**
 * Dead-Letter Queue (DLQ) for permanently failed messages.
 *
 * Messages that exhaust their delivery retry limit are moved here so they can
 * be safely stored and manually investigated rather than being lost.
 *
 * Storage is an append-only JSON file when a `filePath` is supplied; otherwise
 * the queue is held in memory only (useful for tests).
 */

import * as fs from 'fs';
import * as path from 'path';
import { randomUUID } from 'crypto';

/** A single permanently-failed message held in the dead-letter queue. */
export interface DeadLetter {
  /** Unique identifier for this dead-letter entry */
  id: string;
  /** The raw wire payload that failed to deliver */
  payload: string;
  /** Human-readable reason the message was dead-lettered */
  reason: string;
  /** Number of delivery attempts made before giving up */
  attempts: number;
  /** Timestamp (ms) when the message was dead-lettered */
  failedAt: number;
}

/** Input used to enqueue a new dead-letter entry. */
export interface DeadLetterInput {
  payload: string;
  reason: string;
  attempts: number;
}

/** Configuration for the dead-letter queue. */
export interface DeadLetterQueueOptions {
  /**
   * Path to the JSON file used to persist dead-letter entries.
   * When omitted, entries are stored in memory only.
   */
  filePath?: string;
}

export class DeadLetterQueue {
  private entries: DeadLetter[] = [];
  private readonly filePath?: string;

  constructor(options: DeadLetterQueueOptions = {}) {
    this.filePath = options.filePath;
    this.load();
  }

  /** Add a permanently-failed message to the queue and persist it. */
  add(input: DeadLetterInput): DeadLetter {
    const entry: DeadLetter = {
      id: randomUUID(),
      payload: input.payload,
      reason: input.reason,
      attempts: input.attempts,
      failedAt: Date.now(),
    };
    this.entries.push(entry);
    this.persist();
    return entry;
  }

  /** Return a copy of all dead-letter entries. */
  list(): DeadLetter[] {
    return [...this.entries];
  }

  /** Look up a single dead-letter entry by id. */
  get(id: string): DeadLetter | null {
    return this.entries.find((e) => e.id === id) ?? null;
  }

  /** Remove an entry by id (e.g., after manual investigation). Returns true if removed. */
  remove(id: string): boolean {
    const idx = this.entries.findIndex((e) => e.id === id);
    if (idx === -1) return false;
    this.entries.splice(idx, 1);
    this.persist();
    return true;
  }

  /** Remove all entries. */
  clear(): void {
    this.entries = [];
    this.persist();
  }

  /** Number of entries currently in the queue. */
  size(): number {
    return this.entries.length;
  }

  /** Load persisted entries from disk, if a file store is configured. */
  private load(): void {
    if (!this.filePath || !fs.existsSync(this.filePath)) return;
    try {
      const raw = fs.readFileSync(this.filePath, 'utf8');
      const parsed = JSON.parse(raw);
      if (Array.isArray(parsed)) this.entries = parsed as DeadLetter[];
    } catch {
      // Corrupt or unreadable store — start empty rather than crash.
      this.entries = [];
    }
  }

  /** Write the current entries to disk, if a file store is configured. */
  private persist(): void {
    if (!this.filePath) return;
    fs.mkdirSync(path.dirname(this.filePath), { recursive: true });
    fs.writeFileSync(this.filePath, JSON.stringify(this.entries, null, 2), 'utf8');
  }
}
