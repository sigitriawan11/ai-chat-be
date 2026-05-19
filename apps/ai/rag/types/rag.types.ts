export interface ChunkMetadata {
  sourceFile: string;
  chunkIndex: number;
  totalChunks: number;
}

export interface DocumentChunk {
  id: string;
  content: string;
  metadata: ChunkMetadata;
}

export interface EmbeddedChunk {
  id: string;
  content: string;
  embedding: number[];
  metadata: ChunkMetadata;
}

export interface RetrievedChunk {
  id: string;
  content: string;
  metadata: ChunkMetadata;
  similarityScore: number;
}

export interface MarkdownLoaderConfig {
  /** Absolute path to the folder containing .md knowledge files (searched recursively). */
  knowledgePath: string;
  /**
   * Maximum chunk size in approximate tokens.
   * Approximation used: 1 whitespace-separated word ≈ 1 token.
   * This is sufficient for mixed prose/code markdown content.
   */
  chunkSize: number;
  /**
   * Number of tokens to overlap between consecutive chunks.
   * Overlap preserves context across chunk boundaries so a RAG retriever
   * can return coherent passages that start mid-section.
   */
  overlapSize: number;
}
