import type {
  BulletElement,
  CodeElement,
  HeadingElement,
  MarkdownElement,
  NumberedElement,
  ParagraphElement,
  TableElement,
} from '../interfaces/document.types';

function escapeXmlChars(text: string): string {
  return text
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]/g, '');
}

function stripInlineMarkdown(text: string): string {
  return text
    .replace(/\*\*(.+?)\*\*/g, '$1')
    .replace(/\*(.+?)\*/g, '$1')
    .replace(/`(.+?)`/g, '$1')
    .replace(/~~(.+?)~~/g, '$1')
    .replace(/\[(.+?)\]\(.+?\)/g, '$1');
}

function sanitizeText(text: string): string {
  return escapeXmlChars(stripInlineMarkdown(text));
}

function parseTableRow(line: string): string[] {
  return line
    .split('|')
    .slice(1, -1)
    .map((cell) => sanitizeText(cell.trim()));
}

function isTableSeparator(line: string): boolean {
  return /^\|[\s|:-]+\|$/.test(line.trim());
}

export function parseMarkdownToDocxElements(content: string): MarkdownElement[] {
  const lines = content.split('\n');
  const elements: MarkdownElement[] = [];
  let i = 0;

  while (i < lines.length) {
    const line = lines[i] ?? '';

    // ── Code block ─────────────────────────────────────────────────────────────
    if (line.trimStart().startsWith('```')) {
      const language = line.trim().slice(3).trim() || 'text';
      const codeLines: string[] = [];
      i++;
      while (i < lines.length && !(lines[i] ?? '').trimStart().startsWith('```')) {
        codeLines.push(lines[i] ?? '');
        i++;
      }
      const element: CodeElement = { kind: 'code', language, lines: codeLines };
      elements.push(element);
      i++; // skip closing ```
      continue;
    }

    // ── Heading ────────────────────────────────────────────────────────────────
    const headingMatch = line.match(/^(#{1,3})\s+(.+)$/);
    if (headingMatch) {
      const rawLevel = headingMatch[1]?.length ?? 1;
      const level = (Math.min(rawLevel, 3)) as 1 | 2 | 3;
      const text = sanitizeText((headingMatch[2] ?? '').trim());
      const element: HeadingElement = { kind: 'heading', level, text };
      elements.push(element);
      i++;
      continue;
    }

    // ── Table ──────────────────────────────────────────────────────────────────
    if (line.trim().startsWith('|')) {
      const tableLines: string[] = [];
      while (i < lines.length && (lines[i] ?? '').trim().startsWith('|')) {
        tableLines.push(lines[i] ?? '');
        i++;
      }
      if (tableLines.length >= 2) {
        const headers = parseTableRow(tableLines[0] ?? '');
        const rows: string[][] = [];
        for (let j = 1; j < tableLines.length; j++) {
          const tline = tableLines[j] ?? '';
          if (!isTableSeparator(tline)) {
            rows.push(parseTableRow(tline));
          }
        }
        if (headers.length > 0) {
          const element: TableElement = { kind: 'table', headers, rows };
          elements.push(element);
        }
      }
      continue;
    }

    // ── Bullet list ────────────────────────────────────────────────────────────
    const bulletMatch = line.match(/^(\s*)[-*]\s+(.+)$/);
    if (bulletMatch) {
      const indent = bulletMatch[1]?.length ?? 0;
      const text = sanitizeText((bulletMatch[2] ?? '').trim());
      const element: BulletElement = {
        kind: 'bullet',
        text,
        level: Math.floor(indent / 2),
      };
      elements.push(element);
      i++;
      continue;
    }

    // ── Numbered list ──────────────────────────────────────────────────────────
    const numberedMatch = line.match(/^(\s*)\d+\.\s+(.+)$/);
    if (numberedMatch) {
      const indent = numberedMatch[1]?.length ?? 0;
      const text = sanitizeText((numberedMatch[2] ?? '').trim());
      const element: NumberedElement = {
        kind: 'numbered',
        text,
        level: Math.floor(indent / 2),
      };
      elements.push(element);
      i++;
      continue;
    }

    // ── Empty line ─────────────────────────────────────────────────────────────
    if (line.trim() === '') {
      i++;
      continue;
    }

    // ── Regular paragraph ──────────────────────────────────────────────────────
    const text = sanitizeText(line.trim());
    if (text) {
      const element: ParagraphElement = { kind: 'paragraph', text };
      elements.push(element);
    }
    i++;
  }

  return elements;
}
