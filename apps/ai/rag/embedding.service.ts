/**
 * embedding.service.ts
 *
 * Converts text into vector embeddings using the Ollama /api/embeddings endpoint.
 * Used as the core embedding layer of the RAG pipeline.
 *
 * Environment variables:
 *   OLLAMA_BASE_URL         — Ollama host (default: http://localhost:11434)
 *   OLLAMA_EMBEDDING_MODEL  — model name  (default: nomic-embed-text)
 */
import type { DocumentChunk, EmbeddedChunk } from './types/rag.types';

const EMBED_BATCH_SIZE = 10;
const BATCH_PAUSE_MS = 200;

interface OllamaEmbeddingRequest {
  model: string;
  prompt: string;
}

interface OllamaEmbeddingResponse {
  embedding: number[];
}

export class EmbeddingService {
  private readonly baseUrl: string;
  /** Exposes the configured model name so callers can log it. */
  readonly model: string;

  constructor(
    baseUrl = process.env['OLLAMA_BASE_URL'] ?? 'http://localhost:11434',
    model = process.env['OLLAMA_EMBEDDING_MODEL'] ?? 'nomic-embed-text',
  ) {
    this.baseUrl = baseUrl;
    this.model = model;
  }

  /**
   * Sends a single text string to the Ollama embedding endpoint and returns
   * the resulting vector as `number[]`.
   *
   * @throws {Error} if Ollama is unreachable or returns a non-OK status.
   */
  async embedText(text: string): Promise<number[]> {
    const body: OllamaEmbeddingRequest = { model: this.model, prompt: text };

    let response: Response;
    try {
      response = await fetch(`${this.baseUrl}/api/embeddings`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      });
    } catch (cause) {
      throw new Error(
        `Ollama is unreachable at ${this.baseUrl}. Is it running?`,
        { cause },
      );
    }

    if (!response.ok) {
      const errorBody = await response.text().catch(() => '');
      throw new Error(
        `Ollama embedding API error ${response.status} ${response.statusText}: ${errorBody}`,
      );
    }

    const data = (await response.json()) as OllamaEmbeddingResponse;
    return data.embedding;
  }

  /**
   * Embeds all chunks in batches of {@link EMBED_BATCH_SIZE}.
   * A short pause between batches prevents overwhelming Ollama.
   *
   * Per-chunk errors are caught and logged — a single failure never
   * aborts the whole batch.  Failed chunks are omitted from the result.
   */
  async embedChunks(chunks: DocumentChunk[]): Promise<EmbeddedChunk[]> {
    const results: EmbeddedChunk[] = [];
    const total = chunks.length;
    let skipped = 0;

    for (let batchStart = 0; batchStart < chunks.length; batchStart += EMBED_BATCH_SIZE) {
      const batch = chunks.slice(batchStart, batchStart + EMBED_BATCH_SIZE);

      for (const chunk of batch) {
        const current = results.length + skipped + 1;
        console.log(`  Embedding chunk ${current} of ${total}: ${chunk.id}`);

        try {
          const embedding = await this.embedText(chunk.content);
          results.push({
            id: chunk.id,
            content: chunk.content,
            embedding,
            metadata: chunk.metadata,
          });
        } catch (err) {
          skipped++;
          const message = err instanceof Error ? err.message : String(err);
          console.warn(`  ⚠️  Skipped chunk "${chunk.id}": ${message}`);
        }
      }

      const isLastBatch = batchStart + EMBED_BATCH_SIZE >= chunks.length;
      if (!isLastBatch) {
        await new Promise<void>((resolve) => setTimeout(resolve, BATCH_PAUSE_MS));
      }
    }

    if (skipped > 0) {
      console.log(`\n  ⚠️  Total skipped due to errors: ${skipped} chunk(s)`);
    }

    return results;
  }
}
