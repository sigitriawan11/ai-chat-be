export interface ChromaConfig {
  host: string;
  port: number;
  apiVersion: string;
  serverUrl: string;
  baseUrl: string;
  collections: {
    dataEngineer: string;
  };
}

const host = process.env['CHROMA_HOST'] ?? 'localhost';
const port = parseInt(process.env['CHROMA_PORT'] ?? '8000', 10);
const apiVersion = process.env['CHROMA_API_VERSION'] ?? 'v2';

export const chromaConfig: ChromaConfig = {
  host,
  port,
  apiVersion,
  serverUrl: `http://${host}:${port}`,
  baseUrl: `http://${host}:${port}/api/${apiVersion}`,
  collections: {
    dataEngineer: 'data_engineer_knowledge',
  },
};
