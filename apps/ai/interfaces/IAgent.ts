export interface IAgent {
  readonly name: string;
  readonly description: string;

  /** Non-streaming chat — resolves full response string. */
  chat(sessionId: string, userMessage: string): Promise<string>;

  /** Streaming chat — yields text chunks as they arrive from Ollama. */
  chatStream(sessionId: string, userMessage: string): AsyncGenerator<string, void, unknown>;

  /** Clear in-memory history for a given session. */
  clearMemory(sessionId: string): void;
}
