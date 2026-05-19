import { IAgent } from '../interfaces/IAgent';
import { OllamaService, OllamaChatMessage } from '../services/ollama.service';
import { FALLBACK_SYSTEM_PROMPT } from '../../prompts/fallback.prompt';

const MEMORY_WINDOW = 20;

function sanitizeInput(raw: string): string {
  return raw
    .trim()
    .replace(/[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]/g, '')
    .replace(/`{3,}/g, '```')
    .slice(0, 4000);
}

export class FallbackAgent implements IAgent {
  readonly name = 'FallbackAgent';
  readonly description =
    'General-purpose assistant that handles out-of-scope questions and redirects users to Data Engineering topics.';

  private readonly ollama: OllamaService;
  private readonly sessions = new Map<string, OllamaChatMessage[]>();

  constructor(ollamaService?: OllamaService) {
    this.ollama = ollamaService ?? new OllamaService();
  }

  private getHistory(sessionId: string): OllamaChatMessage[] {
    if (!this.sessions.has(sessionId)) {
      this.sessions.set(sessionId, []);
    }
    return this.sessions.get(sessionId)!;
  }

  private appendAndTrim(sessionId: string, ...messages: OllamaChatMessage[]): void {
    const history = this.getHistory(sessionId);
    history.push(...messages);
    if (history.length > MEMORY_WINDOW) {
      history.splice(0, history.length - MEMORY_WINDOW);
    }
  }

  clearMemory(sessionId: string): void {
    this.sessions.delete(sessionId);
  }

  private buildMessages(sessionId: string, userMessage: string): OllamaChatMessage[] {
    return [
      { role: 'system', content: FALLBACK_SYSTEM_PROMPT },
      ...this.getHistory(sessionId),
      { role: 'user', content: userMessage },
    ];
  }

  async chat(sessionId: string, userMessage: string): Promise<string> {
    const clean = sanitizeInput(userMessage);
    const messages = this.buildMessages(sessionId, clean);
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
    const messages = this.buildMessages(sessionId, clean);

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
