export interface SearchResult {
  title: string;
  url: string;
  snippet: string;
}

interface WikipediaSummary {
  title: string;
  extract: string;
  content_urls?: { desktop?: { page?: string } };
}

interface WikipediaSections {
  sections?: Array<{ title?: string; content?: string }>;
}

interface DuckDuckGoResponse {
  AbstractText?: string;
  AbstractURL?: string;
  RelatedTopics?: Array<{ Text?: string; FirstURL?: string }>;
}

interface TavilyResponse {
  results?: Array<{ title?: string; url?: string; content?: string }>;
}

interface SerpApiResponse {
  organic_results?: Array<{ title?: string; link?: string; snippet?: string }>;
}

const FETCH_TIMEOUT_MS = 8000;

async function fetchWithTimeout(url: string, options?: RequestInit): Promise<Response> {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), FETCH_TIMEOUT_MS);
  try {
    return await fetch(url, { ...options, signal: controller.signal });
  } finally {
    clearTimeout(timer);
  }
}

// ── Wikipedia provider ────────────────────────────────────────────────────────

async function searchWikipedia(query: string): Promise<SearchResult[]> {
  const encoded = encodeURIComponent(query);

  // Try English Wikipedia first, then Indonesian
  for (const lang of ['en', 'id']) {
    try {
      const summaryUrl = `https://${lang}.wikipedia.org/api/rest_v1/page/summary/${encoded}`;
      const res = await fetchWithTimeout(summaryUrl);
      if (!res.ok) continue;

      const data = (await res.json()) as WikipediaSummary;
      if (!data.extract || data.extract.length < 50) continue;

      const results: SearchResult[] = [
        {
          title: data.title,
          url: data.content_urls?.desktop?.page ?? `https://${lang}.wikipedia.org/wiki/${encoded}`,
          snippet: data.extract.slice(0, 300),
        },
      ];

      // Sections fetch disabled — keep context small for 3B model
      return results;
    } catch {
      continue;
    }
  }

  return [];
}

// ── DuckDuckGo provider ───────────────────────────────────────────────────────

async function searchDuckDuckGo(query: string): Promise<SearchResult[]> {
  const url = `https://api.duckduckgo.com/?q=${encodeURIComponent(query)}&format=json&no_html=1&skip_disambig=1`;
  const res = await fetchWithTimeout(url);
  if (!res.ok) return [];

  const data = (await res.json()) as DuckDuckGoResponse;
  const results: SearchResult[] = [];

  if (data.AbstractText && data.AbstractText.length > 50) {
    results.push({
      title: query,
      url: data.AbstractURL ?? '',
      snippet: data.AbstractText.slice(0, 400),
    });
  }

  const related = (data.RelatedTopics ?? [])
    .filter((t) => t.Text && t.Text.length > 30)
    .slice(0, 2);

  for (const topic of related) {
    results.push({
      title: topic.Text?.slice(0, 60) ?? query,
      url: topic.FirstURL ?? '',
      snippet: topic.Text?.slice(0, 200) ?? '',
    });
  }

  return results;
}

// ── Tavily provider ───────────────────────────────────────────────────────────

async function searchTavily(query: string, apiKey: string): Promise<SearchResult[]> {
  const res = await fetchWithTimeout('https://api.tavily.com/search', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      api_key: apiKey,
      query,
      search_depth: 'basic',
      max_results: 5,
      include_raw_content: false,
    }),
  });

  if (!res.ok) return [];

  const data = (await res.json()) as TavilyResponse;
  return (data.results ?? []).map((r) => ({
    title: r.title ?? query,
    url: r.url ?? '',
    snippet: (r.content ?? '').slice(0, 800),
  }));
}

// ── SerpAPI provider ──────────────────────────────────────────────────────────

async function searchSerpApi(query: string, apiKey: string): Promise<SearchResult[]> {
  const url = `https://serpapi.com/search?q=${encodeURIComponent(query)}&api_key=${apiKey}&engine=google&num=5`;
  const res = await fetchWithTimeout(url);
  if (!res.ok) return [];

  const data = (await res.json()) as SerpApiResponse;
  return (data.organic_results ?? []).map((r) => ({
    title: r.title ?? query,
    url: r.link ?? '',
    snippet: (r.snippet ?? '').slice(0, 600),
  }));
}

// ── HTML stripper ─────────────────────────────────────────────────────────────

function stripHtml(html: string): string {
  return html
    .replace(/<[^>]*>/g, ' ')
    .replace(/&amp;/g, '&')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'")
    .replace(/&nbsp;/g, ' ')
    .replace(/\s{2,}/g, ' ')
    .trim();
}

// ── WebSearchService ──────────────────────────────────────────────────────────

export class WebSearchService {
  /** Search across providers in priority order. Never throws — returns [] on failure. */
  async search(query: string): Promise<SearchResult[]> {
    const tavilyKey = process.env['TAVILY_API_KEY'];
    const serpKey = process.env['SERPAPI_KEY'];

    // Priority: Tavily (if key) → SerpAPI (if key) → Wikipedia → DuckDuckGo
    const providers: Array<() => Promise<SearchResult[]>> = [];

    if (tavilyKey) providers.push(() => searchTavily(query, tavilyKey));
    if (serpKey) providers.push(() => searchSerpApi(query, serpKey));
    providers.push(() => searchWikipedia(query));
    providers.push(() => searchDuckDuckGo(query));

    for (const provider of providers) {
      try {
        const results = await provider();
        if (results.length > 0) return results;
      } catch {
        continue;
      }
    }

    return [];
  }

  /** Format search results as a context block for the LLM prompt. */
  formatContextForPrompt(results: SearchResult[], query: string): string {
    if (results.length === 0) return '';

    const entries = results
      .slice(0, 2)
      .map((r, i) => `[${i + 1}] ${r.title}: ${r.snippet}`)
      .join('\n');

    return (
      `--- WEB SEARCH CONTEXT for "${query}" ---\n` +
      `Use the following information to enrich the document. Verify facts, expand with your knowledge, and do NOT copy verbatim:\n\n` +
      entries +
      `\n--- END OF WEB SEARCH CONTEXT ---`
    );
  }
}
