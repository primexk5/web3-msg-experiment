import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { DeadLetterQueue } from '../src/core/dlq';
import { MessagingNode } from '../src/node';

describe('DeadLetterQueue storage', () => {
  it('adds and lists entries', () => {
    const dlq = new DeadLetterQueue();
    const entry = dlq.add({ payload: 'm1', reason: 'failed', attempts: 3 });

    expect(entry.id).toEqual(expect.any(String));
    expect(entry.failedAt).toEqual(expect.any(Number));
    expect(dlq.size()).toBe(1);
    expect(dlq.list()).toEqual([entry]);
  });

  it('retrieves an entry by id and returns null for unknown ids', () => {
    const dlq = new DeadLetterQueue();
    const entry = dlq.add({ payload: 'm1', reason: 'failed', attempts: 1 });

    expect(dlq.get(entry.id)).toEqual(entry);
    expect(dlq.get('does-not-exist')).toBeNull();
  });

  it('removes entries and reports whether removal happened', () => {
    const dlq = new DeadLetterQueue();
    const entry = dlq.add({ payload: 'm1', reason: 'failed', attempts: 1 });

    expect(dlq.remove(entry.id)).toBe(true);
    expect(dlq.size()).toBe(0);
    expect(dlq.remove(entry.id)).toBe(false);
  });

  it('clears all entries', () => {
    const dlq = new DeadLetterQueue();
    dlq.add({ payload: 'a', reason: 'r', attempts: 1 });
    dlq.add({ payload: 'b', reason: 'r', attempts: 1 });

    dlq.clear();
    expect(dlq.size()).toBe(0);
  });

  describe('file persistence', () => {
    let dir: string;
    let filePath: string;

    beforeEach(() => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dlq-'));
      filePath = path.join(dir, 'nested', 'dlq.json');
    });

    afterEach(() => {
      fs.rmSync(dir, { recursive: true, force: true });
    });

    it('persists entries to disk and reloads them in a new instance', () => {
      const dlq = new DeadLetterQueue({ filePath });
      const entry = dlq.add({ payload: 'persisted', reason: 'failed', attempts: 4 });

      expect(fs.existsSync(filePath)).toBe(true);

      const reloaded = new DeadLetterQueue({ filePath });
      expect(reloaded.list()).toEqual([entry]);
    });

    it('starts empty when the store is corrupt', () => {
      fs.mkdirSync(path.dirname(filePath), { recursive: true });
      fs.writeFileSync(filePath, 'not json', 'utf8');

      const dlq = new DeadLetterQueue({ filePath });
      expect(dlq.size()).toBe(0);
    });
  });
});

describe('MessagingNode → DLQ routing', () => {
  let node: MessagingNode;

  afterEach(() => {
    node?.close();
  });

  it('routes a message to the DLQ when delivery is permanently failed', async () => {
    const dlq = new DeadLetterQueue();
    // Port 0 lets the OS pick a free port; no peers means delivery cannot succeed.
    node = new MessagingNode(0, [], undefined, { maxRetries: 2, retryDelayMs: 0, dlq });

    const delivered = await node.broadcast('unroutable message');

    expect(delivered).toBe(false);
    expect(dlq.size()).toBe(1);
    const [entry] = dlq.list();
    expect(entry.payload).toBe('unroutable message');
    expect(entry.attempts).toBe(3); // initial attempt + 2 retries
    expect(entry.reason).toContain('exhausting retries');
  });

  it('does not dead-letter when no DLQ is configured', async () => {
    node = new MessagingNode(0);
    const delivered = await node.broadcast('no dlq');
    expect(delivered).toBe(false);
  });
});
