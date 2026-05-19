import { chromaConfig } from '../rag/chroma.config.js';

export interface CollectionInfo {
  id: string;
  name: string;
  metadata: Record<string, unknown> | null;
}

export interface HeartbeatResult {
  status: 'ok';
  nanoseconds: number;
}

interface ChromaHeartbeatResponse {
  'nanosecond heartbeat': number;
}

interface ChromaCollectionResponse {
  id: string;
  name: string;
  metadata: Record<string, unknown> | null;
}

export class ChromaService {
  private readonly baseUrl: string;

  constructor(baseUrl = chromaConfig.baseUrl) {
    this.baseUrl = baseUrl;
  }

  private async request<T>(
    path: string,
    options: RequestInit = {},
  ): Promise<T> {
    let response: Response;
    try {
      response = await fetch(`${this.baseUrl}${path}`, {
        ...options,
        headers: { 'Content-Type': 'application/json' },
      });
    } catch (cause) {
      throw new Error(
        `ChromaDB is unreachable at ${this.baseUrl}. Is it running?`,
        { cause },
      );
    }

    if (!response.ok) {
      const body = await response.text().catch(() => '');
      throw new Error(
        `ChromaDB API error ${response.status} ${response.statusText}: ${body}`,
      );
    }

    return response.json() as Promise<T>;
  }

  async heartbeat(): Promise<HeartbeatResult> {
    const data = await this.request<ChromaHeartbeatResponse>('/heartbeat');
    return { status: 'ok', nanoseconds: data['nanosecond heartbeat'] };
  }

  async createCollection(name: string): Promise<CollectionInfo> {
    return this.request<CollectionInfo>('/collections', {
      method: 'POST',
      body: JSON.stringify({ name }),
    });
  }

  async getCollection(name: string): Promise<CollectionInfo> {
    const encoded = encodeURIComponent(name);
    const data = await this.request<ChromaCollectionResponse>(
      `/collections/${encoded}`,
    );
    return {
      id: data.id,
      name: data.name,
      metadata: data.metadata,
    };
  }

  async deleteCollection(name: string): Promise<void> {
    const encoded = encodeURIComponent(name);
    await this.request<unknown>(`/collections/${encoded}`, {
      method: 'DELETE',
    });
  }
}
