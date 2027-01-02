import { describe, expect, it } from 'vitest';
import { formatJsonLossless, parseLosslessPayloadResponse } from '../../../src/api/rawJson';

describe('lossless payload JSON parser', () => {
  it('preserves integers beyond Number.MAX_SAFE_INTEGER (9007199254740993) verbatim', () => {
    const rawBody =
      '{"job_id":"job_01","pipeline":"default-transform","revision":"1","status":"COMPLETED",' +
      '"data":{"entity_id":"ent-1","value":9007199254740993,"nested":{"big":-9007199254740993,"arr":[1,9007199254740995]},"escaped":"a\\"b\\\\c"},' +
      '"recorded_at":"2027-01-02T00:00:00Z"}';

    const parsed = parseLosslessPayloadResponse(rawBody);
    expect(parsed.job_id).toBe('job_01');
    expect(parsed.pipeline).toBe('default-transform');
    expect(parsed.rawDataJson).toContain('9007199254740993');
    expect(parsed.rawDataJson).not.toContain('9007199254740992');
    expect(parsed.formattedDataJson).toContain('"value": 9007199254740993');
    expect(parsed.formattedDataJson).toContain('"big": -9007199254740993');
    expect(parsed.formattedDataJson).toContain('9007199254740995');
    expect(parsed.formattedDataJson).toContain('"escaped": "a\\"b\\\\c"');
  });

  it('formats empty objects and arrays cleanly', () => {
    expect(formatJsonLossless('{"a":{},"b":[]}')).toBe('{\n  "a": {},\n  "b": []\n}');
  });

  it('rejects payload responses missing data field', () => {
    expect(() =>
      parseLosslessPayloadResponse('{"job_id":"job_01","pipeline":"p","revision":"1","status":"ACCEPTED","recorded_at":"2027-01-02T00:00:00Z"}'),
    ).toThrow(/data/);
  });
});
