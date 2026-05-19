# AI Modular Assistant Platform — Copilot Instructions

## Project Overview
This is a modular AI platform with specialized agents running on local LLM via Ollama (Qwen2.5 3B).
Architecture: Next.js frontend → Express API Gateway → AI Router → Specialized Agents → Ollama.

## Tech Stack
- **Frontend**: Next.js 14+, TypeScript, Tailwind CSS, Ant Design
- **Backend**: Node.js, Express.js, TypeScript
- **AI Runtime**: Ollama (local) with Qwen2.5 3B model
- **Database**: PostgreSQL
- **Future**: ChromaDB, LangGraph, Docker, Redis

## Folder Structure
```
apps/
├── frontend/        # Next.js app
├── backend/         # Express API Gateway
├── ai/              # AI router, agents, services
├── prompts/         # System prompts per agent (separate files)
├── memory/          # Agent memory & session management
├── knowledge/       # RAG documents & embeddings
└── docs/            # Project documentation
```

## Architecture Rules
- Every AI agent MUST have: its own system prompt file in `apps/prompts/`, isolated memory context, and a typed interface
- The AI Router in `apps/ai/router/` decides which agent handles a request based on keyword/intent detection
- All Ollama calls go through a single `OllamaService` wrapper — never call Ollama directly from routes
- Agents: CodingAgent, EnglishTutorAgent, DataEngineerAgent, UIDesignerAgent (easily extendable)
- Use streaming responses for all AI chat endpoints

## Coding Standards

### TypeScript
- Strict mode enabled — no `any` types unless absolutely necessary, prefer `unknown`
- All agent interfaces must implement the `IAgent` interface
- Use Zod for runtime validation of all user inputs and AI outputs
- Prefer `interface` over `type` for object shapes

### Backend (Express)
- Route handlers must be thin — delegate all logic to services
- All AI endpoints must have: rate limiting, input sanitization, prompt injection protection
- Use `async/await` with proper error handling — never unhandled promise rejections
- Streaming endpoints use `res.setHeader('Content-Type', 'text/event-stream')`

### Frontend (Next.js)
- App Router pattern — use Server Components by default, Client Components only when needed
- All AI chat UI uses streaming with `ReadableStream` or `EventSource`
- Ant Design components + Tailwind utilities (no custom CSS unless necessary)
- TypeScript strict — all props fully typed

### Agent Development Pattern
When adding a new agent, always:
1. Create `apps/prompts/{agentName}.prompt.ts` with the system prompt
2. Create `apps/ai/agents/{AgentName}Agent.ts` implementing `IAgent`
3. Add routing logic in `apps/ai/router/AgentRouter.ts`
4. Export from `apps/ai/index.ts`
5. Write unit tests in `apps/ai/agents/__tests__/`

## Current Agents & Their Domains
- **CodingAgent**: API generation, backend architecture, debugging, clean code, DB integration
- **EnglishTutorAgent**: Grammar correction, vocabulary, speaking simulation, translation
- **DataEngineerAgent**: SQL generation, ETL pipelines, Kafka, PostgreSQL optimization, Data Warehouse
- **UIDesignerAgent**: UI component suggestions, layout design, Tailwind/AntD recommendations

## Performance Constraints
- AI response target: < 15 seconds on 8GB RAM
- Model: Qwen2.5 3B (lightweight, local)
- Never load all agents simultaneously — lazy-initialize
- Memory per session must be bounded (max 20 messages history window)

## Security Rules
- Always sanitize user input before passing to prompts
- Escape special characters that could break prompt structure
- Never expose system prompts in API responses
- Validate content-type and request size before AI processing
- Rate limit: max 10 requests/minute per session

## File Naming Conventions
- Agent files: `{Name}Agent.ts` (PascalCase)
- Prompt files: `{agentName}.prompt.ts` (camelCase)
- Service files: `{name}.service.ts`
- Router files: `{name}.router.ts`
- Types: `{name}.types.ts`

## What Copilot Should Prioritize
- Modular, extensible patterns (new agents should be addable in < 30 min)
- Separation of concerns (prompts ≠ logic ≠ routing)
- Lightweight implementations (no heavy frameworks)
- Clean TypeScript with full type safety
- Comments for complex AI logic only — self-documenting code preferred