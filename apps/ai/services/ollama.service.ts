export interface OllamaChatMessage {
  role: 'system' | 'user' | 'assistant';
  content: string;
}

interface OllamaStreamChunk {
  message: OllamaChatMessage;
  done: boolean;
}

export class OllamaService {
  private readonly baseUrl: string;
  private readonly model: string;

  constructor(
    baseUrl = process.env['OLLAMA_BASE_URL'] ?? 'http://localhost:11434',
    model = process.env['OLLAMA_MODEL'] ?? 'qwen2.5:3b',
  ) {
    this.baseUrl = baseUrl;
    this.model = model;
  }

  async *chatStream(messages: OllamaChatMessage[]): AsyncGenerator<string, void, unknown> {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 300000);

    const response = await fetch(`${this.baseUrl}/api/chat`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        model: this.model,
        messages,
        stream: true,
      }),
      signal: controller.signal,
    });

    if (!response.ok || !response.body) {
      clearTimeout(timeout);
      throw new Error(`Ollama API error: ${response.status} ${response.statusText}`);
    }

    clearTimeout(timeout);

    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';

    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) break;

        buffer += decoder.decode(value, { stream: true });
        const lines = buffer.split('\n');
        buffer = lines.pop() ?? '';

        for (const line of lines) {
          if (!line.trim()) continue;
          try {
            const chunk = JSON.parse(line) as OllamaStreamChunk;
            if (chunk.message?.content) {
              yield chunk.message.content;
            }
          } catch {
            // skip malformed NDJSON lines
          }
        }
      }
    } finally {
      reader.releaseLock();
    }
  }

  async chat(messages: OllamaChatMessage[]): Promise<string> {
    let result = '';
    for await (const chunk of this.chatStream(messages)) {
      result += chunk;
    }
    return result;
  }
}
