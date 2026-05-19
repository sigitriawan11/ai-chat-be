const DOCUMENT_KEYWORDS: readonly string[] = [
  // Indonesian
  'jadikan word',
  'buat word',
  'export word',
  'download word',
  'jadikan dokumen',
  'buat dokumen',
  'simpan dokumen',
  'jadikan makalah',
  'buat makalah',
  'tulis makalah',
  'jadikan laporan',
  'buat laporan',
  'tulis laporan',
  'jadikan file',
  'export file',
  'save as file',
  'dalam bentuk word',
  'format word',
  'format dokumen',
  'bisa didownload',
  'yang bisa didownload',
  'buat proposal',
  'tulis proposal',
  'buat paper',
  'export docx',
  // English
  'make it a document',
  'export to word',
  'save as word',
  'create a report',
  'write a report',
  'generate report',
  'export document',
  'generate docx',
  'downloadable file',
  'make a paper',
  'create documentation',
  'generate documentation',
];

export function detectDocumentIntent(message: string): boolean {
  const lower = message.toLowerCase();
  return DOCUMENT_KEYWORDS.some((kw) => lower.includes(kw));
}
