import { createApp } from './server';

const PORT = Number(process.env['PORT'] ?? 3001);
const app = createApp();

app.listen(PORT, () => {
  console.log(`🚀 Server running  → http://localhost:${PORT}`);
  console.log(`❤️  Health check   → http://localhost:${PORT}/health`);
  console.log(`🤖 Chat endpoint   → POST http://localhost:${PORT}/api/chat`);
});
