import type { ReactNode } from 'react';

export interface DataTableColumn<T> {
  key: string;
  header: string;
  render: (row: T) => ReactNode;
}

export interface DataTableProps<T> {
  caption: string;
  columns: ReadonlyArray<DataTableColumn<T>>;
  rows: ReadonlyArray<T>;
  rowKey: (row: T) => string;
  loading?: boolean;
  emptyMessage?: string;
}

export function DataTable<T>({
  caption,
  columns,
  rows,
  rowKey,
  loading = false,
  emptyMessage = 'No records found.',
}: DataTableProps<T>) {
  if (loading && rows.length === 0) {
    return (
      <div className="ew-table-wrap" role="status" aria-live="polite">
        <div className="ew-empty">Loading {caption.toLowerCase()}…</div>
      </div>
    );
  }

  if (rows.length === 0) {
    return (
      <div className="ew-table-wrap" role="status" aria-live="polite">
        <div className="ew-empty">{emptyMessage}</div>
      </div>
    );
  }

  return (
    <div className="ew-table-wrap">
      <table className="ew-table" aria-label={caption}>
        <thead>
          <tr>
            {columns.map((col) => (
              <th key={col.key} scope="col">
                {col.header}
              </th>
            ))}
          </tr>
        </thead>
        <tbody>
          {rows.map((row) => (
            <tr key={rowKey(row)}>
              {columns.map((col) => (
                <td key={col.key}>{col.render(row)}</td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
