import { Router } from 'express';
import { createReadStream } from 'fs';
import path from 'path';
import { z } from 'zod';
import mime from 'mime-types';
import sanitize from 'sanitize-filename';
import { v4 as uuidv4 } from 'uuid';
import { DocumentService } from '../../ai/services/document.service';
import {
  deleteTempFile,
  getTempFilePath,
} from '../temp-file.service';

const router = Router();
const documentService = new DocumentService();

const DOCX_MIME =
  'application/vnd.openxmlformats-officedocument.wordprocessingml.document' as const;

const exportSchema = z.object({
  content: z.string().min(1).max(100_000),
  title: z.string().min(1).max(500),
});

// ── POST /api/export/word ─────────────────────────────────────────────────────
// Accepts markdown content, returns a .docx binary stream.

router.post('/word', async (req, res) => {
  const parsed = exportSchema.safeParse(req.body);
  if (!parsed.success) {
    res.status(400).json({ error: 'Invalid input', details: parsed.error.flatten() });
    return;
  }

  const { content, title } = parsed.data;

  try {
    const buffer = await documentService.generateDocx(content, title);
    const safeTitle = sanitize(title.trim()) || `document-${uuidv4()}`;
    const filename = `${safeTitle}.docx`;

    res.setHeader('Content-Type', DOCX_MIME);
    res.setHeader('Content-Disposition', `attachment; filename="${filename}"`);
    res.setHeader('Cache-Control', 'no-store');
    res.setHeader('Content-Length', String(buffer.length));
    res.send(buffer);
  } catch (err) {
    const message = err instanceof Error ? err.message : 'Document generation failed';
    res.status(500).json({ error: message });
  }
});

// ── GET /api/export/download/:filename ───────────────────────────────────────
// Streams a previously generated temp file and auto-deletes after transfer.

router.get('/download/:filename', async (req, res) => {
  const rawFilename = req.params['filename'];
  if (!rawFilename) {
    res.status(400).json({ error: 'Filename is required' });
    return;
  }

  const safe = sanitize(rawFilename);
  if (!safe) {
    res.status(400).json({ error: 'Invalid filename' });
    return;
  }

  const filePath = await getTempFilePath(safe);
  if (!filePath) {
    res.status(404).json({ error: 'File not found or has expired' });
    return;
  }

  const mimeType = mime.lookup(filePath) || DOCX_MIME;
  const displayName = path.basename(filePath);

  res.setHeader('Content-Type', mimeType);
  res.setHeader('Content-Disposition', `attachment; filename="${displayName}"`);
  res.setHeader('Cache-Control', 'no-store');

  const fileStream = createReadStream(filePath);

  fileStream.on('error', (err) => {
    console.error(`[export] Stream error for ${displayName}:`, err.message);
    if (!res.headersSent) {
      res.status(500).json({ error: 'Failed to read file' });
    } else {
      res.destroy(err);
    }
  });

  // Auto-cleanup after the response is fully sent
  res.on('finish', () => {
    deleteTempFile(filePath).catch(() => undefined);
  });

  fileStream.pipe(res);
});

export default router;
