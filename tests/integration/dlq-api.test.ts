import request from 'supertest';
import { createApp } from '../../src/api/app';
import { DeadLetterQueue } from '../../src/core/dlq';

describe('GET /api/dlq', () => {
  it('lists dead-lettered messages', async () => {
    const dlq = new DeadLetterQueue();
    const entry = dlq.add({ payload: 'm1', reason: 'failed', attempts: 3 });
    const app = createApp(dlq);

    const res = await request(app).get('/api/dlq');

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ success: true, count: 1, messages: [entry] });
  });

  it('views a single dead-lettered message by id', async () => {
    const dlq = new DeadLetterQueue();
    const entry = dlq.add({ payload: 'm1', reason: 'failed', attempts: 3 });
    const app = createApp(dlq);

    const res = await request(app).get(`/api/dlq/${entry.id}`);

    expect(res.status).toBe(200);
    expect(res.body).toEqual({ success: true, message: entry });
  });

  it('returns 404 for an unknown message id', async () => {
    const app = createApp(new DeadLetterQueue());

    const res = await request(app).get('/api/dlq/missing');

    expect(res.status).toBe(404);
    expect(res.body.success).toBe(false);
  });

  it('does not mount the DLQ routes when no queue is configured', async () => {
    const app = createApp();

    const res = await request(app).get('/api/dlq');

    expect(res.status).toBe(404);
  });
});
