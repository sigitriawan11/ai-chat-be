import fs from 'fs';
import path from 'path';
import type { DocumentChunk, MarkdownLoaderConfig } from './types/rag.types';

// ---------------------------------------------------------------------------
// Default config — paths are resolved relative to this file so the loader
// works whether called from ts-node (source) or compiled JS (dist/).
// __dirname is a CJS built-in; this project compiles to CJS (no "type":"module").
// ---------------------------------------------------------------------------

export const DEFAULT_LOADER_CONFIG: MarkdownLoaderConfig = {
  knowledgePath:
    process.env['KNOWLEDGE_PATH'] ??
    path.resolve(__dirname, '..', 'knowledge'),
  chunkSize: 500,   // ≈ 500 tokens (1 word ≈ 1 token approximation)
  overlapSize: 50,  // ≈ 50 token overlap to preserve cross-boundary context
};

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/**
 * Reads all `.md` files under `config.knowledgePath` (recursive), splits each
 * file into overlapping chunks, and returns a flat array of {@link DocumentChunk}.
 *
 * @throws {Error} if the knowledge directory does not exist or contains no .md files.
 */
export function loadMarkdownChunks(
  config: MarkdownLoaderConfig = DEFAULT_LOADER_CONFIG,
): DocumentChunk[] {
  const files = findMarkdownFiles(config.knowledgePath);

  if (files.length === 0) {
    throw new Error(
      `No .md files found in knowledge directory: ${config.knowledgePath}`,
    );
  }

  const allChunks: DocumentChunk[] = [];

  for (const filePath of files) {
    const fileName = path.basename(filePath);
    console.log(`  Loading file: ${fileName}...`);

    let content: string;
    try {
      content = fs.readFileSync(filePath, 'utf-8');
    } catch (cause) {
      throw new Error(`Failed to read file: ${filePath}`, { cause });
    }

    const chunkTexts = splitIntoChunks(
      content,
      config.chunkSize,
      config.overlapSize,
    );
    const totalChunks = chunkTexts.length;

    for (let i = 0; i < chunkTexts.length; i++) {
      const chunkContent = chunkTexts[i];
      if (chunkContent === undefined) continue; // satisfy noUncheckedIndexedAccess

      allChunks.push({
        id: `${fileName}::chunk-${i}`,
        content: chunkContent,
        metadata: {
          sourceFile: fileName,
          chunkIndex: i,
          totalChunks,
        },
      });
    }
  }

  return allChunks;
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

/**
 * Recursively finds all `.md` files inside `dir`, sorted alphabetically.
 *
 * @throws {Error} if `dir` does not exist.
 */
function findMarkdownFiles(dir: string): string[] {
  if (!fs.existsSync(dir)) {
    throw new Error(`Knowledge directory not found: ${dir}`);
  }

  const results: string[] = [];
  const entries = fs.readdirSync(dir, { withFileTypes: true });

  for (const entry of entries) {
    const fullPath = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      results.push(...findMarkdownFiles(fullPath));
    } else if (entry.isFile() && entry.name.endsWith('.md')) {
      results.push(fullPath);
    }
  }

  return results.sort();
}

/**
 * Splits `content` into overlapping word-based chunks.
 *
 * Token approximation: 1 whitespace-delimited word ≈ 1 token.
 * This avoids a tokenizer dependency while staying within ~10 % of real
 * token counts for typical English + SQL/code markdown documents.
 *
 * @param content       - Raw markdown text.
 * @param chunkSizeTokens - Target chunk size in approximate tokens.
 * @param overlapTokens   - Number of tokens shared with the previous chunk.
 * @returns Array of chunk strings; empty array if content is blank.
 */
function splitIntoChunks(
  content: string,
  chunkSizeTokens: number,
  overlapTokens: number,
): string[] {
  const words = content.split(/\s+/).filter((w) => w.length > 0);
  if (words.length === 0) return [];

  // Step size guarantees forward progress even with large overlaps.
  const step = Math.max(1, chunkSizeTokens - overlapTokens);
  const chunks: string[] = [];

  for (let i = 0; i < words.length; i += step) {
    const slice = words.slice(i, i + chunkSizeTokens);
    chunks.push(slice.join(' '));

    // Stop once we've included the last word in a chunk to avoid an empty tail.
    if (i + chunkSizeTokens >= words.length) break;
  }

  return chunks;
}
