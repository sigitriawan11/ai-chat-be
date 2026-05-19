/**
 * Strips document-intent keywords from a user message to extract the core search topic.
 *
 * Examples:
 *   "buat makalah tentang Data Warehouse"  → "Data Warehouse"
 *   "tolong buatkan laporan tentang Kafka"  → "Kafka"
 *   "generate docx about blockchain"        → "blockchain"
 *   "jadikan word untuk machine learning"   → "machine learning"
 */
export function extractSearchQuery(message: string): string {
  let query = message.trim().replace(/\s+/g, ' ');

  // Remove leading polite openers
  query = query.replace(
    /^(tolong\s+|please\s+|bisakah\s+(kamu|anda|kau)\s+|can\s+you\s+|could\s+you\s+)/i,
    '',
  );

  // Remove document action verbs
  query = query.replace(
    /\b(jadikan|buat(kan)?|tulis(kan)?|generate|create|make|write|export|download|save|simpan|hasilkan)\s+/gi,
    '',
  );

  // Remove document type nouns
  query = query.replace(
    /\b(word|dokumen|document|makalah|laporan|report|paper|proposal|file|docx|documentation)\s*/gi,
    '',
  );

  // Remove connector prepositions
  query = query.replace(
    /\b(tentang|mengenai|perihal|about|on|for|untuk|regarding|terkait(\s+dengan)?|berkaitan\s+dengan|dalam\s+bentuk|dalam\s+format)\s+/gi,
    '',
  );

  // Strip leading/trailing punctuation and whitespace
  query = query.replace(/^[-–:,.\s]+|[-–:,.\s]+$/g, '').trim();

  // Fallback to original message if nothing remains
  return query.length > 0 ? query : message.trim();
}
