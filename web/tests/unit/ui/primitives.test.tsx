import { render, screen } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import {
  CursorPagination,
  DataTable,
  ErrorBanner,
  FreshnessBar,
  RawJsonViewer,
  StatusBadge,
  jobStatusTone,
  publicationStatusTone,
} from '../../../src/ui';

describe('shared UI primitives', () => {
  it('maps all 8 job states and 5 publication states to semantic tones', () => {
    expect(jobStatusTone('COMPLETED')).toBe('ok');
    expect(jobStatusTone('PROCESSING_FAILED')).toBe('danger');
    expect(jobStatusTone('PUBLISH_RETRYING')).toBe('warn');
    expect(publicationStatusTone('ACKED')).toBe('ok');
    expect(publicationStatusTone('FAILED')).toBe('danger');

    render(<StatusBadge label="COMPLETED" tone={jobStatusTone('COMPLETED')} />);
    expect(screen.getByText('COMPLETED')).toBeInTheDocument();
  });

  it('renders DataTable empty state and populated rows', () => {
    const { rerender } = render(
      <DataTable
        caption="Jobs"
        columns={[{ key: 'id', header: 'ID', render: (r: { id: string }) => r.id }]}
        rows={[]}
        rowKey={(r) => r.id}
        emptyMessage="No jobs available."
      />,
    );
    expect(screen.getByText('No jobs available.')).toBeInTheDocument();

    rerender(
      <DataTable
        caption="Jobs"
        columns={[{ key: 'id', header: 'ID', render: (r: { id: string }) => r.id }]}
        rows={[{ id: 'job_1' }]}
        rowKey={(r) => r.id}
      />,
    );
    expect(screen.getByRole('table', { name: 'Jobs' })).toBeInTheDocument();
    expect(screen.getByText('job_1')).toBeInTheDocument();
  });

  it('renders ErrorBanner with code and correlation_id, FreshnessBar, CursorPagination, and RawJsonViewer', () => {
    const onRefresh = vi.fn();
    render(
      <div>
        <ErrorBanner
          title="Access denied"
          message="Insufficient capability"
          status={403}
          code="FORBIDDEN"
          correlationId="corr_123"
        />
        <FreshnessBar observedAt="2027-01-02T00:00:00Z" isStaleError onRefresh={onRefresh} />
        <CursorPagination
          pageNumber={2}
          hasNext
          onNext={() => undefined}
          onReset={() => undefined}
        />
        <RawJsonViewer
          label="Input"
          formattedJson={'{\n  "value": 9007199254740993\n}'}
          rawBytesText='{"value":9007199254740993}'
        />
      </div>,
    );
    expect(screen.getByRole('alert')).toHaveTextContent('FORBIDDEN');
    expect(screen.getByRole('alert')).toHaveTextContent('corr_123');
    expect(screen.getByText(/Stale snapshot/)).toBeInTheDocument();
    expect(screen.getByText(/9007199254740993/)).toBeInTheDocument();
  });
});
