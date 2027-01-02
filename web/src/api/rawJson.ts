import type { JobState, LosslessPayloadResponse } from './types';

/**
 * Losslessly extracts the exact raw JSON substring of the top-level `"data"` property
 * from a PayloadResponse HTTP body without passing `"data"` through IEEE-754 JSON.parse,
 * preserving integers beyond Number.MAX_SAFE_INTEGER (e.g. 9007199254740993).
 */

function skipWhitespace(src: string, idx: number): number {
  let i = idx;
  while (i < src.length) {
    const ch = src.charCodeAt(i);
    if (ch === 0x20 || ch === 0x09 || ch === 0x0a || ch === 0x0d) {
      i++;
    } else {
      break;
    }
  }
  return i;
}

function scanJsonStringEnd(src: string, start: number): number {
  if (src[start] !== '"') {
    throw new Error('Expected JSON string');
  }
  let i = start + 1;
  while (i < src.length) {
    const ch = src[i];
    if (ch === '\\') {
      i += 2;
      continue;
    }
    if (ch === '"') {
      return i + 1;
    }
    i++;
  }
  throw new Error('Unterminated JSON string');
}

function scanJsonValueEnd(src: string, start: number): number {
  const i0 = skipWhitespace(src, start);
  if (i0 >= src.length) {
    throw new Error('Unexpected end of JSON value');
  }
  const ch = src[i0];
  if (ch === '"') {
    return scanJsonStringEnd(src, i0);
  }
  if (ch === '{' || ch === '[') {
    const open = ch;
    const close = ch === '{' ? '}' : ']';
    let depth = 0;
    let i = i0;
    while (i < src.length) {
      const c = src[i];
      if (c === '"') {
        i = scanJsonStringEnd(src, i);
        continue;
      }
      if (c === open) {
        depth++;
      } else if (c === close) {
        depth--;
        if (depth === 0) {
          return i + 1;
        }
      }
      i++;
    }
    throw new Error('Unterminated JSON container');
  }
  // Primitive (number, true, false, null)
  let i = i0;
  while (i < src.length) {
    const c = src[i];
    if (c === ',' || c === '}' || c === ']' || c === ' ' || c === '\t' || c === '\n' || c === '\r') {
      break;
    }
    i++;
  }
  if (i === i0) {
    throw new Error('Empty JSON primitive');
  }
  return i;
}

/**
 * Formats a valid raw JSON string with 2-space indentation while preserving every
 * numeric token, string literal, and key verbatim (never invoking Number()/JSON.parse on values).
 */
export function formatJsonLossless(rawJson: string): string {
  const out: string[] = [];
  let indent = 0;
  let i = 0;
  const n = rawJson.length;

  const pushNewlineIndent = (level: number) => {
    out.push('\n');
    out.push('  '.repeat(level));
  };

  while (i < n) {
    i = skipWhitespace(rawJson, i);
    if (i >= n) {
      break;
    }
    const ch = rawJson[i];
    if (ch === '"') {
      const end = scanJsonStringEnd(rawJson, i);
      out.push(rawJson.slice(i, end));
      i = end;
      continue;
    }
    if (ch === '{' || ch === '[') {
      const closeChar = ch === '{' ? '}' : ']';
      const nextIdx = skipWhitespace(rawJson, i + 1);
      if (nextIdx < n && rawJson[nextIdx] === closeChar) {
        out.push(ch + closeChar);
        i = nextIdx + 1;
        continue;
      }
      out.push(ch);
      indent++;
      pushNewlineIndent(indent);
      i++;
      continue;
    }
    if (ch === '}' || ch === ']') {
      indent = Math.max(0, indent - 1);
      pushNewlineIndent(indent);
      out.push(ch);
      i++;
      continue;
    }
    if (ch === ',') {
      out.push(',');
      pushNewlineIndent(indent);
      i++;
      continue;
    }
    if (ch === ':') {
      out.push(': ');
      i++;
      continue;
    }
    const end = scanJsonValueEnd(rawJson, i);
    out.push(rawJson.slice(i, end));
    i = end;
  }

  return out.join('');
}

/**
 * Parses an EventWorks PayloadResponse HTTP body while extracting `"data"` losslessly.
 */
export function parseLosslessPayloadResponse(bodyText: string): LosslessPayloadResponse {
  const startObj = skipWhitespace(bodyText, 0);
  if (bodyText[startObj] !== '{') {
    throw new Error('PayloadResponse root must be a JSON object');
  }

  let dataStart = -1;
  let dataEnd = -1;
  let i = skipWhitespace(bodyText, startObj + 1);

  while (i < bodyText.length && bodyText[i] !== '}') {
    const keyStart = i;
    const keyEnd = scanJsonStringEnd(bodyText, keyStart);
    const key = JSON.parse(bodyText.slice(keyStart, keyEnd)) as string;
    i = skipWhitespace(bodyText, keyEnd);
    if (bodyText[i] !== ':') {
      throw new Error('Expected ":" after object key in PayloadResponse');
    }
    const valStart = skipWhitespace(bodyText, i + 1);
    const valEnd = scanJsonValueEnd(bodyText, valStart);
    if (key === 'data') {
      dataStart = valStart;
      dataEnd = valEnd;
    }
    i = skipWhitespace(bodyText, valEnd);
    if (bodyText[i] === ',') {
      i = skipWhitespace(bodyText, i + 1);
    } else if (bodyText[i] !== '}') {
      throw new Error('Expected "," or "}" in PayloadResponse');
    }
  }

  if (dataStart < 0 || dataEnd < 0) {
    throw new Error('PayloadResponse missing required "data" field');
  }

  const rawDataJson = bodyText.slice(dataStart, dataEnd);
  // Replace "data" with null solely for safe metadata JSON.parse without touching numeric payload fidelity.
  const metaBody = `${bodyText.slice(0, dataStart)}null${bodyText.slice(dataEnd)}`;
  const meta = JSON.parse(metaBody) as {
    job_id: string;
    pipeline: string;
    revision: string;
    status: JobState;
    processor_id?: string;
    processor_version?: string;
    schema_digest?: string;
    recorded_at: string;
  };

  return {
    job_id: meta.job_id,
    pipeline: meta.pipeline,
    revision: meta.revision,
    status: meta.status,
    processor_id: meta.processor_id,
    processor_version: meta.processor_version,
    schema_digest: meta.schema_digest,
    recorded_at: meta.recorded_at,
    rawDataJson,
    formattedDataJson: formatJsonLossless(rawDataJson),
  };
}
