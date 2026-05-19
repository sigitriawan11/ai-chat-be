import { promises as fs } from 'fs';
import path from 'path';
import os from 'os';
import { v4 as uuidv4 } from 'uuid';
import sanitize from 'sanitize-filename';

const TEMP_DIR_NAME = 'ai-docx-exports';

async function ensureTempDir(): Promise<string> {
  const dir = path.join(os.tmpdir(), TEMP_DIR_NAME);
  await fs.mkdir(dir, { recursive: true });
  return dir;
}

/**
 * Saves `buffer` to a file named `filename` inside the OS temp directory.
 * Returns the absolute path to the written file.
 */
export async function saveTempFile(buffer: Buffer, filename: string): Promise<string> {
  const dir = await ensureTempDir();
  const safe = sanitize(filename) || `doc-${uuidv4()}.docx`;
  const filePath = path.join(dir, safe);
  await fs.writeFile(filePath, buffer);
  return filePath;
}

/**
 * Deletes a temp file. Swallows errors if the file is already gone.
 */
export async function deleteTempFile(filePath: string): Promise<void> {
  try {
    await fs.unlink(filePath);
  } catch {
    // File already removed — safe to ignore
  }
}

/**
 * Resolves `filename` to its full path inside the temp directory.
 * Returns `null` if the file does not exist or the name is invalid.
 */
export async function getTempFilePath(filename: string): Promise<string | null> {
  const safe = sanitize(filename);
  if (!safe) return null;

  const dir = await ensureTempDir();
  const filePath = path.join(dir, safe);

  // Prevent path traversal: verify the resolved path stays inside tempDir
  const resolvedDir = path.resolve(dir);
  const resolvedFile = path.resolve(filePath);
  if (!resolvedFile.startsWith(resolvedDir + path.sep)) return null;

  try {
    await fs.access(resolvedFile);
    return resolvedFile;
  } catch {
    return null;
  }
}

/** Generates a unique absolute file path inside the temp directory. */
export async function generateTempPath(extension = 'docx'): Promise<string> {
  const dir = await ensureTempDir();
  return path.join(dir, `${uuidv4()}.${extension}`);
}
