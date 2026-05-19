import { Router } from 'express';
import { z } from 'zod';
import sanitize from 'sanitize-filename';
import { v4 as uuidv4 } from 'uuid';
import { resolveAgent } from '../../ai/router/AgentRouter';
import { detectDocumentIntent } from '../../ai/router/document-intent';
import { extractSearchQuery } from '../../ai/router/query-extractor';
import { DocumentService } from '../../ai/services/document.service';
import { OllamaService } from '../../ai/services/ollama.service';
import { WebSearchService } from '../../ai/services/web-search.service';
import { DOCUMENT_SYSTEM_PROMPT } from '../../prompts/document.prompt';
import { saveTempFile } from '../temp-file.service';

const router = Router();

const documentService = new DocumentService();
const ollamaService = new OllamaService();
const webSearchService = new WebSearchService();

const DOCX_MIME =
  'application/vnd.openxmlformats-officedocument.wordprocessingml.document' as const;

const chatSchema = z.object({
  message: z.string().min(1).max(4000),
  sessionId: z.string().min(1).default('default'),
});

/** Extracts the first H1 heading from markdown as the document title. */
function extractTitle(markdown: string): string {
  const match = markdown.match(/^#\s+(.+)$/m);
  return match?.[1]?.trim() ?? 'Generated Document';
}

router.post('/', async (req, res) => {
  req.setTimeout(300000);
  res.setTimeout(300000);

  const parsed = chatSchema.safeParse(req.body);
  if (!parsed.success) {
    res.status(400).json({ error: 'Invalid input', details: parsed.error.flatten() });
    return;
  }

  const { message, sessionId } = parsed.data;

  // ── Document intent: generate .docx instead of streaming chat ─────────────
  if (detectDocumentIntent(message)) {
    try {
      // Search web for topic context (best-effort — never throws)
      const searchQuery = extractSearchQuery(message);
      const searchResults = await webSearchService.search(searchQuery).catch(() => []);
      const searchContext = webSearchService.formatContextForPrompt(searchResults, searchQuery);

      // Build user message with optional search context prepended
      const userContent = searchContext ? `${searchContext}\n\n${message}` : message;

      const markdown = await ollamaService.chat([
        { role: 'system', content: DOCUMENT_SYSTEM_PROMPT },
        { role: 'user', content: userContent },
      ]);

      const title = extractTitle(markdown);
      const buffer = await documentService.generateDocx(markdown, title);

      const safeTitle = sanitize(title) || `document-${uuidv4()}`;
      const filename = `${safeTitle}-${uuidv4().slice(0, 8)}.docx`;

      await saveTempFile(buffer, filename);

      res.json({
        type: 'document',
        title,
        filename,
        downloadUrl: `/api/export/download/${encodeURIComponent(filename)}`,
        mimeType: DOCX_MIME,
      });
    } catch (err) {
      const errMsg = err instanceof Error ? err.message : 'Document generation failed';
      res.status(500).json({ error: errMsg });
    }
    return;
  }

  // ── Regular streaming chat ─────────────────────────────────────────────────
  const agent = resolveAgent(message);

  res.setHeader('Content-Type', 'text/event-stream');
  res.setHeader('Cache-Control', 'no-cache');
  res.setHeader('Connection', 'keep-alive');
  res.flushHeaders();

  try {
    for await (const chunk of agent.chatStream(sessionId, message)) {
      res.write(`data: ${JSON.stringify({ chunk })}\n\n`);
    }
    res.write('data: [DONE]\n\n');
  } catch {
    res.write(`data: ${JSON.stringify({ error: 'Stream error occurred' })}\n\n`);
  } finally {
    res.end();
  }
});

export default router;
