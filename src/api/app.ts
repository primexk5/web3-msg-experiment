import express, { Express } from 'express';
import { handleEIP712Validation } from './eip712-endpoint';
import { DeadLetterQueue } from '../core/dlq';
import { createDlqRouter } from './dlq-routes';

export function createApp(dlq?: DeadLetterQueue): Express {
  const app = express();

  app.use(express.json());

  app.post('/api/eip712/validate', handleEIP712Validation);

  // Expose the dead-letter queue for inspection when one is configured.
  if (dlq) {
    app.use('/api/dlq', createDlqRouter(dlq));
  }

  return app;
}
