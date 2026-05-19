/**
 * test-retriever.ts
 *
 * Manual smoke-test for the retriever pipeline.
 * Sends a sample query, prints the top-K retrieved chunks and their scores.
 *
 * Usage:
 *   npm run test:retriever
 *
 * Prerequisites:
 *   1. ChromaDB is running  (docker run -p 8000:8000 chromadb/chroma)
 *   2. Ollama is running    (ollama serve)
 *   3. Knowledge is indexed (npm run embed:knowledge)
 *
 * Optional env vars:
 *   TEST_QUERY   — override the default query string
 *   TOP_K        — number of results to retrieve (default: 5, max: 10)
 */
import { RetrieverService } from '../retriever.service';

const DEFAULT_QUERY = 'bagaimana cara optimasi query PostgreSQL?';
const TOP_K = process.env['TOP_K'] !== undefined
  ? parseInt(process.env['TOP_K'], 10)
  : 5;

async function main(): Promise<void> {
  const query = process.env['TEST_QUERY'] ?? DEFAULT_QUERY;

  console.log('━'.repeat(60));
  console.log('🧪 Retriever Smoke Test');
  console.log('━'.repeat(60));
  console.log(`Query : "${query}"`);
  console.log(`Top-K : ${TOP_K}`);
  console.log('━'.repeat(60));

  const retriever = new RetrieverService();

  let chunks;
  try {
    chunks = await retriever.retrieve(query, TOP_K);
  } catch (err) {
    const message = err instanceof Error ? err.message : String(err);
    console.error(`\n❌ Retrieval failed:\n   ${message}`);
    process.exit(1);
  }

  if (chunks.length === 0) {
    console.warn('\n⚠️  No chunks returned. Is the collection populated?');
    console.warn('   Run: npm run embed:knowledge');
    process.exit(0);
  }

  console.log(`\n📋 Top ${chunks.length} results:\n`);

  for (let i = 0; i < chunks.length; i++) {
    const chunk = chunks[i];
    if (chunk === undefined) continue;

    const score = (chunk.similarityScore * 100).toFixed(1);
    const preview = chunk.content.replace(/\s+/g, ' ').slice(0, 120);

    console.log(`  [${ i + 1 }] Score: ${score}%  |  Source: ${chunk.metadata.sourceFile}`);
    console.log(`      ID     : ${chunk.id}`);
    console.log(`      Chunk  : ${chunk.metadata.chunkIndex + 1} / ${chunk.metadata.totalChunks}`);
    console.log(`      Preview: ${preview}…`);
    console.log();
  }

  // ── Show formatted context (as it would be injected into a prompt) ────────
  console.log('━'.repeat(60));
  console.log('📝 Formatted context (as injected into agent prompt):');
  console.log('━'.repeat(60));
  console.log(retriever.formatContext(chunks));
  console.log('━'.repeat(60) + '\n');
}

main().catch((err: unknown) => {
  const message = err instanceof Error ? err.message : String(err);
  console.error(`\n❌ Unexpected error: ${message}`);
  process.exit(1);
});
