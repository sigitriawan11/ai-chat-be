export interface DocumentGenerationResult {
  type: 'document';
  title: string;
  filename: string;
  downloadUrl: string;
  mimeType: 'application/vnd.openxmlformats-officedocument.wordprocessingml.document';
}

export interface HeadingElement {
  kind: 'heading';
  level: 1 | 2 | 3;
  text: string;
}

export interface ParagraphElement {
  kind: 'paragraph';
  text: string;
}

export interface BulletElement {
  kind: 'bullet';
  text: string;
  level: number;
}

export interface NumberedElement {
  kind: 'numbered';
  text: string;
  level: number;
}

export interface CodeElement {
  kind: 'code';
  language: string;
  lines: string[];
}

export interface TableElement {
  kind: 'table';
  headers: string[];
  rows: string[][];
}

export type MarkdownElement =
  | HeadingElement
  | ParagraphElement
  | BulletElement
  | NumberedElement
  | CodeElement
  | TableElement;
