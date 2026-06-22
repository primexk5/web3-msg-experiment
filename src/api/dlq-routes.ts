/**
 * Read API for the dead-letter queue.
 *
 * Lets operators view messages that permanently failed delivery so they can
 * be manually investigated.
 */

import { Router } from 'express';
import { DeadLetterQueue } from '../core/dlq';

/**
 * Build an Express router exposing the dead-letter queue.
 *
 *   GET /        → list all dead-lettered messages
 *   GET /:id     → view a single dead-lettered message
 */
export function createDlqRouter(dlq: DeadLetterQueue): Router {
  const router = Router();

  router.get('/', (_req, res) => {
    res.status(200).json({
      success: true,
      count: dlq.size(),
      messages: dlq.list(),
    });
  });

  router.get('/:id', (req, res) => {
    const entry = dlq.get(req.params.id);
    if (!entry) {
      res.status(404).json({
        success: false,
        error: 'Dead-letter message not found',
      });
      return;
    }
    res.status(200).json({ success: true, message: entry });
  });

  return router;
}
