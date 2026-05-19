import { IAgent } from '../interfaces/IAgent';
import { OllamaService, OllamaChatMessage } from '../services/ollama.service';
import { DATA_ENGINEER_SYSTEM_PROMPT } from '../../prompts/dataEngineer.prompt';
import { RetrieverService } from '../rag/retriever.service';

const MEMORY_WINDOW = 20; // max user+assistant messages retained per session

/** Removes characters that can break prompt structure or attempt injection. */
function sanitizeInput(raw: string): string {
  return raw
    .trim()
    .replace(/[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]/g, '') // strip control chars
    .replace(/`{3,}/g, '```')                            // collapse excessive backticks
    .slice(0, 4000);                                     // hard cap: ~1000 tokens
}

export class DataEngineerAgent implements IAgent {
  readonly name = 'DataEngineerAgent';
  readonly description =
    'Specialist in SQL generation, ETL pipelines, Kafka architecture, PostgreSQL optimisation, and Data Warehouse design.';

  private readonly ollama: OllamaService;
  private readonly retriever: RetrieverService;

  /** Per-session rolling message history (user + assistant turns only). */
  private readonly sessions = new Map<string, OllamaChatMessage[]>();

  constructor(ollamaService?: OllamaService, retrieverService?: RetrieverService) {
    this.ollama = ollamaService ?? new OllamaService();
    this.retriever = retrieverService ?? new RetrieverService();
  }

  // ── Memory helpers ──────────────────────────────────────────────────────────

  private getHistory(sessionId: string): OllamaChatMessage[] {
    if (!this.sessions.has(sessionId)) {
      this.sessions.set(sessionId, []);
    }
    return this.sessions.get(sessionId)!;
  }

  private appendAndTrim(sessionId: string, ...messages: OllamaChatMessage[]): void {
    const history = this.getHistory(sessionId);
    history.push(...messages);

    // Keep only the last MEMORY_WINDOW messages (user+assistant pairs)
    if (history.length > MEMORY_WINDOW) {
      history.splice(0, history.length - MEMORY_WINDOW);
    }
  }

  clearMemory(sessionId: string): void {
    this.sessions.delete(sessionId);
  }

  // ── RAG retrieval ────────────────────────────────────────────────────────────

  /**
   * Retrieves relevant knowledge chunks for `userMessage` and returns a
   * formatted context block ready for system-prompt injection.
   * Returns `null` if ChromaDB is unavailable — agent falls back gracefully.
   */
  private async fetchRagContext(userMessage: string): Promise<string | null> {
    try {
      const chunks = await this.retriever.retrieve(userMessage, 3);
      if (chunks.length === 0) return null;

      const sources = [...new Set(chunks.map((c) => c.metadata.sourceFile))];
      console.log(`  [RAG] Injecting ${chunks.length} chunk(s) from: ${sources.join(', ')}`);

      return this.retriever.formatContext(chunks);
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      console.warn(`  [RAG] ⚠️  RAG unavailable, running without context: ${msg}`);
      return null;
    }
  }

  // ── Prompt assembly ─────────────────────────────────────────────────────────

  private buildMessages(
    sessionId: string,
    userMessage: string,
    ragContext: string | null,
  ): OllamaChatMessage[] {
    const systemPrompt =
      ragContext !== null
        ? `${DATA_ENGINEER_SYSTEM_PROMPT}\n\n---KNOWLEDGE BASE---\n${ragContext}\n---END KNOWLEDGE BASE---`
        : DATA_ENGINEER_SYSTEM_PROMPT;

    return [
      { role: 'system', content: systemPrompt },
      ...this.getHistory(sessionId),
      { role: 'user', content: userMessage },
    ];
  }

  // ── Public API ───────────────────────────────────────────────────────────────

  async chat(sessionId: string, userMessage: string): Promise<string> {
    const clean = sanitizeInput(userMessage);
    const ragContext = await this.fetchRagContext(clean);
    const messages = this.buildMessages(sessionId, clean, ragContext);
    const response = await this.ollama.chat(messages);

    this.appendAndTrim(
      sessionId,
      { role: 'user', content: clean },
      { role: 'assistant', content: response },
    );

    return response;
  }

  async *chatStream(sessionId: string, userMessage: string): AsyncGenerator<string, void, unknown> {
    const clean = sanitizeInput(userMessage);
    const ragContext = await this.fetchRagContext(clean);
    const messages = this.buildMessages(sessionId, clean, ragContext);

    let fullResponse = '';
    for await (const chunk of this.ollama.chatStream(messages)) {
      fullResponse += chunk;
      yield chunk;
    }

    this.appendAndTrim(
      sessionId,
      { role: 'user', content: clean },
      { role: 'assistant', content: fullResponse },
    );
  }
}
