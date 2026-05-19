/**
 * retriever.service.ts
 *
 * Retrieves the most relevant knowledge chunks from ChromaDB for a given
 * query string, using vector similarity search (cosine distance).
 *
 * Typical usage inside an agent:
 *   const retriever = new RetrieverService();
 *   const chunks    = await retriever.retrieve(userQuery);
 *   const context   = retriever.formatContext(chunks);
 *   // inject `context` into the agent system prompt
 */
import { ChromaClient, IncludeEnum } from 'chromadb';
import type { EmbeddingFunction } from 'chromadb';
import { EmbeddingService } from './embedding.service';
import { chromaConfig } from './chroma.config';
import type { ChunkMetadata, RetrievedChunk } from './types/rag.types';

const MAX_TOP_K = 10;
const DEFAULT_TOP_K = 5;

export class RetrieverService {
  private readonly chroma: ChromaClient;
  private readonly embedder: EmbeddingService;
  private readonly collectionName: string;

  constructor(
    collectionName = chromaConfig.collections.dataEngineer,
    embedder = new EmbeddingService(),
  ) {
    this.chroma = new ChromaClient({ path: chromaConfig.serverUrl });
    this.embedder = embedder;
    this.collectionName = collectionName;
  }

  /**
   * Embeds `query`, queries ChromaDB for the `topK` most similar chunks,
   * and returns them ordered by descending similarity (highest first).
   *
   * @param query  - Natural language question from the user.
   * @param topK   - How many chunks to return. Capped at {@link MAX_TOP_K}.
   */
  async retrieve(
    query: string,
    topK: number = DEFAULT_TOP_K,
  ): Promise<RetrievedChunk[]> {
    const k = Math.min(topK, MAX_TOP_K);

    console.log(`\n🔍 Retriever — query: "${query.slice(0, 80)}${query.length > 80 ? '…' : ''}"`);
    console.log(`   topK: ${k}  |  collection: "${this.collectionName}"`);

    // ── 1. Embed the query ─────────────────────────────────────────────────
    let queryEmbedding: number[];
    try {
      queryEmbedding = await this.embedder.embedText(query);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      throw new Error(`Failed to embed query: ${msg}`, { cause: err });
    }

    // ── 2. Get (or validate) collection ───────────────────────────────────
    // Pass a no-op EmbeddingFunction so ChromaDB does not attempt to
    // instantiate DefaultEmbeddingFunction (which triggers a warning when
    // @chroma-core/default-embed is not installed). We embed queries
    // ourselves via EmbeddingService above.
    const noopEmbedFn: EmbeddingFunction = {
      generate: async (_texts: string[]) => [],
    };

    let collection;
    try {
      collection = await this.chroma.getCollection({
        name: this.collectionName,
        embeddingFunction: noopEmbedFn,
      });
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      throw new Error(
        `ChromaDB collection "${this.collectionName}" not found or unreachable. ` +
          `Run \`npm run embed:knowledge\` first. Details: ${msg}`,
        { cause: err },
      );
    }

    const count = await collection.count();
    if (count === 0) {
      throw new Error(
        `Collection "${this.collectionName}" exists but is empty. ` +
          `Run \`npm run embed:knowledge\` to populate it.`,
      );
    }

    // ── 3. Vector similarity query ─────────────────────────────────────────
    let raw;
    try {
      raw = await collection.query({
        queryEmbeddings: [queryEmbedding],
        nResults: k,
        include: [IncludeEnum.documents, IncludeEnum.metadatas, IncludeEnum.distances],
      });
      console.log('Raw distances:', raw.distances);
      console.log('Raw ids:', raw.ids);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      throw new Error(`ChromaDB query failed: ${msg}`, { cause: err });
    }

    // ── 4. Map results → RetrievedChunk[], filter low-relevance chunks ────────
    const ids = raw.ids[0] ?? [];
    const docs = raw.documents[0] ?? [];
    const metas = raw.metadatas[0] ?? [];
    const distances = raw.distances?.[0] ?? [];

    const chunks: RetrievedChunk[] = [];
    for (let i = 0; i < ids.length; i++) {
      const id = ids[i];
      const doc = docs[i];
      const meta = metas[i];
      const dist = distances[i];

      if (id === undefined || doc === null || doc === undefined) continue;

      // ChromaDB cosine distance range: 0 (identical) → 2 (opposite).
      // Normalise to 0–1 similarity: score = 1 - (dist / 2).
      const similarityScore = dist !== undefined ? Math.max(0, 1 - (dist! / 2)) : 0;

      // Skip chunks that are not relevant enough.
      if (similarityScore < 0.75) continue;

      const safeMetadata: ChunkMetadata = {
        sourceFile: typeof meta?.['sourceFile'] === 'string' ? meta['sourceFile'] : '',
        chunkIndex: typeof meta?.['chunkIndex'] === 'number' ? meta['chunkIndex'] : 0,
        totalChunks: typeof meta?.['totalChunks'] === 'number' ? meta['totalChunks'] : 0,
      };

      chunks.push({ id, content: doc, metadata: safeMetadata, similarityScore });
    }

    console.log(`   Found: ${chunks.length} chunk(s) with score ≥ 0.75`);
    return chunks;
  }

  /**
   * Formats an array of retrieved chunks into a single context string
   * suitable for injection into an LLM system prompt.
   *
   * Output format per chunk:
   * ```
   * Source: <sourceFile>
   * <content>
   * ---
   * ```
   */
  formatContext(chunks: RetrievedChunk[]): string {
    if (chunks.length === 0) return '';

    return chunks
      .map((c) => `Source: ${c.metadata.sourceFile}\n${c.content}`)
      .join('\n---\n');
  }
}
