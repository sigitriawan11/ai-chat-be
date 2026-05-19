import express from 'express';
import cors from 'cors';
import rateLimit from 'express-rate-limit';
import chatRouter from './routes/chat.route';
import exportRouter from './routes/export.route';
import { errorMiddleware } from './error.middleware';

export function createApp() {
  const app = express();

  app.use(cors());
  app.use(express.json({ limit: '1mb' }));

  // 10 req/min per session — matches AI agent rate limit policy
  const limiter = rateLimit({
    windowMs: 60 * 1_000,
    max: 10,
    keyGenerator: (req) => req.ip ?? 'unknown',
    message: { error: 'Too many requests. Limit: 10/minute.' },
  });

  app.get('/health', async (_req, res) => {
    try {
      const ollamaUrl = process.env['OLLAMA_BASE_URL'] ?? 'http://localhost:11434';
      const ollamaRes = await fetch(`${ollamaUrl}/api/tags`);
      res.json({ status: 'ok', ollama: ollamaRes.ok ? 'connected' : 'unreachable' });
    } catch {
      res.json({ status: 'ok', ollama: 'unreachable' });
    }
  });

  app.use('/api/chat', limiter, chatRouter);
  app.use('/api/export', exportRouter);

  app.use(errorMiddleware);

  return app;
}
