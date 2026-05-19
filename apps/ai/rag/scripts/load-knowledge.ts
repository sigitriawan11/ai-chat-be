/**
 * load-knowledge.ts
 *
 * Full RAG ingestion pipeline:
 *   1. Read all .md files from the knowledge directory and split into chunks
 *   2. Connect to ChromaDB and resolve which chunks are already stored
 *   3. Embed only the new chunks (via Ollama nomic-embed-text)
 *   4. Persist the embeddings into ChromaDB
 *   5. Print a summary
 *
 * Usage:
 *   npm run load:knowledge           (chunk + embed + store, skip existing)
 *   npm run load:knowledge -- --reset (drop & recreate collection first)
 *   npm run embed:knowledge           (alias — same behaviour)
 *
 * Environment variable overrides:
 *   KNOWLEDGE_PATH          — path to .md knowledge files
 *   CHUNK_SIZE              — tokens per chunk   (default: 500)
 *   OVERLAP_SIZE            — overlap tokens     (default: 50)
 *   OLLAMA_BASE_URL         — Ollama host        (default: http://localhost:11434)
 *   OLLAMA_EMBEDDING_MODEL  — embedding model    (default: nomic-embed-text)
 *   CHROMA_HOST / CHROMA_PORT / CHROMA_API_VERSION
 */
import { ChromaClient } from 'chromadb';
import { loadMarkdownChunks, DEFAULT_LOADER_CONFIG } from '../markdown-loader';
import { EmbeddingService } from '../embedding.service';
import { chromaConfig } from '../chroma.config';
import type { DocumentChunk, EmbeddedChunk, MarkdownLoaderConfig } from '../types/rag.types';

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function fatal(message: string, err: unknown): never {
  const detail = err instanceof Error ? err.message : String(err);
  console.error(`\n❌ ${message}:\n   ${detail}`);
  process.exit(1);
}

const isReset = process.argv.includes('--reset');

function buildConfig(): MarkdownLoaderConfig {
  return {
    ...DEFAULT_LOADER_CONFIG,
    chunkSize:
      process.env['CHUNK_SIZE'] !== undefined
        ? parseInt(process.env['CHUNK_SIZE'], 10)
        : DEFAULT_LOADER_CONFIG.chunkSize,
    overlapSize:
      process.env['OVERLAP_SIZE'] !== undefined
        ? parseInt(process.env['OVERLAP_SIZE'], 10)
        : DEFAULT_LOADER_CONFIG.overlapSize,
  };
}

function printChunkSummary(chunks: DocumentChunk[]): void {
  const byFile = new Map<string, number>();
  for (const chunk of chunks) {
    const prev = byFile.get(chunk.metadata.sourceFile) ?? 0;
    byFile.set(chunk.metadata.sourceFile, prev + 1);
  }

  console.log('\nFile breakdown:');
  for (const [file, count] of byFile) {
    console.log(`  ${file.padEnd(55)} ${String(count).padStart(4)} chunks`);
  }
}

// ---------------------------------------------------------------------------
// Pipeline
// ---------------------------------------------------------------------------

async function main(): Promise<void> {
  const config = buildConfig();

  console.log('━'.repeat(60));
  console.log('📚 RAG Knowledge Ingestion Pipeline');
  console.log('━'.repeat(60));
  console.log(`Knowledge path : ${config.knowledgePath}`);
  console.log(`Chunk size     : ~${config.chunkSize} tokens`);
  console.log(`Overlap size   : ~${config.overlapSize} tokens`);
  console.log(`ChromaDB       : ${chromaConfig.serverUrl}`);
  console.log(`Mode           : ${isReset ? '⚠️  RESET (drop & recreate collection)' : 'incremental (skip existing)'}`);
  console.log('━'.repeat(60));

  // ── 1. Load & chunk ───────────────────────────────────────────────────────
  console.log('\n📂 Step 1/4 — Loading markdown files...');
  const chunks = (() => {
    try {
      return loadMarkdownChunks(config);
    } catch (err) {
      fatal('Failed to load knowledge base', err);
    }
  })();

  printChunkSummary(chunks);
  console.log(`\n  Total chunks loaded: ${chunks.length}`);

  // ── 2. Connect to ChromaDB & resolve existing IDs ─────────────────────────
  console.log('\n📦 Step 2/4 — Connecting to ChromaDB...');
  const client = new ChromaClient({ path: chromaConfig.serverUrl });
  const collectionName = chromaConfig.collections.dataEngineer;

  const collection = await (async () => {
    try {
      if (isReset) {
        // Drop existing collection if it exists, then recreate with cosine metric
        try {
          await client.deleteCollection({ name: collectionName });
          console.log(`  🗑️  Collection reset dengan cosine metric`);
        } catch {
          // Collection may not exist yet — that's fine, just create it
        }
        return await client.createCollection({
          name: collectionName,
          metadata: { 'hnsw:space': 'cosine' },
        });
      }
      return await client.getOrCreateCollection({
        name: collectionName,
        metadata: { 'hnsw:space': 'cosine' },
      });
    } catch (err) {
      fatal(`Cannot reach ChromaDB at ${chromaConfig.serverUrl}. Is it running?`, err);
    }
  })();

  console.log(`  Collection : "${collectionName}"`);

  const allIds = chunks.map((c) => c.id);
  let existingIds = new Set<string>();

  if (!isReset) {
    try {
      const existing = await collection.get({ ids: allIds });
      existingIds = new Set(existing.ids);
    } catch {
      console.warn('  ⚠️  Could not fetch existing IDs — assuming all chunks are new');
    }
  }

  const newChunks = chunks.filter((c) => !existingIds.has(c.id));

  console.log(`  Already stored : ${existingIds.size}`);
  console.log(`  New to embed   : ${newChunks.length}`);

  if (newChunks.length === 0) {
    console.log('\n✅ Knowledge base is already up to date. Nothing to embed.');
    return;
  }

  // ── 3. Embed new chunks ───────────────────────────────────────────────────
  const embedder = new EmbeddingService();
  console.log(`\n🔢 Step 3/4 — Embedding ${newChunks.length} chunks`);
  console.log(`  Model : ${embedder.model}`);
  console.log(`  Batch : ${newChunks.length} chunks in groups of 10\n`);

  const embedded = await (async () => {
    try {
      return await embedder.embedChunks(newChunks);
    } catch (err) {
      fatal('Embedding pipeline failed', err);
    }
  })();

  if (embedded.length === 0) {
    console.error('\n❌ All chunks failed to embed. Check Ollama connection and model.');
    process.exit(1);
  }

  // ── 4. Store in ChromaDB ──────────────────────────────────────────────────
  console.log(`\n💾 Step 4/4 — Storing ${embedded.length} embeddings in ChromaDB...`);

  try {
    await collection.add({
      ids: embedded.map((e: EmbeddedChunk) => e.id),
      embeddings: embedded.map((e: EmbeddedChunk) => e.embedding),
      documents: embedded.map((e: EmbeddedChunk) => e.content),
      metadatas: embedded.map((e: EmbeddedChunk) => ({
        sourceFile: e.metadata.sourceFile,
        chunkIndex: e.metadata.chunkIndex,
        totalChunks: e.metadata.totalChunks,
      })),
    });
  } catch (err) {
    fatal('Failed to store embeddings in ChromaDB', err);
  }

  // ── Summary ───────────────────────────────────────────────────────────────
  const skipped = newChunks.length - embedded.length;
  console.log('\n' + '━'.repeat(60));
  console.log('✅ Ingestion complete');
  console.log('━'.repeat(60));
  console.log(`  Newly embedded & stored : ${embedded.length}`);
  console.log(`  Already existed (skipped): ${existingIds.size}`);
  if (skipped > 0) {
    console.log(`  Failed to embed          : ${skipped}`);
  }
  console.log('━'.repeat(60) + '\n');
}

main().catch((err: unknown) => {
  const message = err instanceof Error ? err.message : String(err);
  console.error(`\n❌ Unexpected error: ${message}`);
  process.exit(1);
});

