const MAX_SPAN_MS = 31 * 24 * 60 * 60 * 1000;

export interface DateRangeValidation {
  valid: boolean;
  error?: string;
  created_from?: string;
  created_to?: string;
}

/**
 * Validates paired UTC RFC3339 date filters matching backend Decision T:
 * - Both omitted: unfiltered historical keyset pagination is allowed.
 * - One supplied without the other: rejected client-side before request.
 * - Span > 31 days or from > to: rejected client-side before request.
 */
export function validatePairedDateRange(fromRaw: string, toRaw: string): DateRangeValidation {
  const fromTrim = fromRaw.trim();
  const toTrim = toRaw.trim();
  if (fromTrim === '' && toTrim === '') {
    return { valid: true };
  }
  if (fromTrim === '' || toTrim === '') {
    return {
      valid: false,
      error: 'Both Created From and Created To must be supplied together (max 31-day span).',
    };
  }
  const fromMs = Date.parse(fromTrim);
  const toMs = Date.parse(toTrim);
  if (Number.isNaN(fromMs) || Number.isNaN(toMs)) {
    return {
      valid: false,
      error: 'Date filters must be valid UTC timestamps (e.g. 2027-01-01T00:00:00Z).',
    };
  }
  if (fromMs > toMs) {
    return {
      valid: false,
      error: 'Created From must be earlier than or equal to Created To.',
    };
  }
  if (toMs - fromMs > MAX_SPAN_MS) {
    return {
      valid: false,
      error: 'Date filter span must not exceed 31 days.',
    };
  }
  return {
    valid: true,
    created_from: new Date(fromMs).toISOString(),
    created_to: new Date(toMs).toISOString(),
  };
}
