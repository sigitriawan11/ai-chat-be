import { DataEngineerAgent } from '../agents/DataEngineerAgent';
import { FallbackAgent } from '../agents/FallbackAgent';
import { DATA_ENGINEER_KEYWORDS } from './keywords/dataEngineer.keywords';
import type { IAgent } from '../interfaces/IAgent';

/** Singleton agent instances — lazy-initialised on first route match. */
let dataEngineerAgent: DataEngineerAgent | undefined;
let fallbackAgent: FallbackAgent | undefined;

function getDataEngineerAgent(): DataEngineerAgent {
  dataEngineerAgent ??= new DataEngineerAgent();
  return dataEngineerAgent;
}

function getFallbackAgent(): FallbackAgent {
  fallbackAgent ??= new FallbackAgent();
  return fallbackAgent;
}

/**
 * Resolves the best-matching agent for a given message.
 * Always returns an agent — FallbackAgent handles out-of-scope questions.
 */
export function resolveAgent(message: string): IAgent {
  const lower = message.toLowerCase();

  if (DATA_ENGINEER_KEYWORDS.some(kw => lower.includes(kw))) {
    return getDataEngineerAgent();
  }

  return getFallbackAgent();
}
