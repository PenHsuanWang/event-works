import fs from 'node:fs';
import path from 'node:path';
import { fireEvent, render, screen } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import { ApiError } from '../../../src/api/errors';
import { ApiErrorAlert } from '../../../src/features/shared/ApiErrorAlert';
import { ConfirmDialog } from '../../../src/ui';

const WEB_ROOT = path.resolve(__dirname, '../../..');

describe('WP-06 security, boundary isolation, CSP, and accessibility hygiene', () => {
  it('enforces shared UI primitive isolation (web/src/ui never imports app/api/auth/features)', () => {
    const uiDir = path.join(WEB_ROOT, 'src', 'ui');
    const files = fs.readdirSync(uiDir).filter((f) => f.endsWith('.ts') || f.endsWith('.tsx'));
    expect(files.length).toBeGreaterThan(0);

    const forbidden = /from\s+['"]\.\.\/(app|api|auth|features|config)/;
    for (const file of files) {
      const content = fs.readFileSync(path.join(uiDir, file), 'utf8');
      expect(content, `src/ui/${file} must not depend on app/api/auth/features`).not.toMatch(forbidden);
    }
  });

  it('keeps web/index.html strictly CSP-compatible (no inline scripts, no external CDN hosts)', () => {
    const html = fs.readFileSync(path.join(WEB_ROOT, 'index.html'), 'utf8');
    expect(html).not.toMatch(/<script(?![^>]*\bsrc=)[^>]*>/i);
    expect(html).not.toMatch(/https?:\/\//i);
  });

  it('renders clear Foundation health-only mode banner on non-JSON 404', () => {
    const foundationErr = new ApiError({
      status: 404,
      code: 'NOT_FOUND',
      message: 'Endpoint or resource not found',
      correlationId: '',
      rawNotFoundNonJson: true,
    });
    render(<ApiErrorAlert error={foundationErr} resourceLabel="overview" />);
    expect(screen.getByRole('alert')).toHaveTextContent('Foundation health-only mode');
    expect(screen.getByRole('alert')).toHaveTextContent('BUSINESS_API_DISABLED');
  });

  it('invokes onClose on native dialog cancel event (Escape key)', () => {
    const onClose = vi.fn();
    render(
      <ConfirmDialog open title="Confirm action" onClose={onClose}>
        <p>Body</p>
      </ConfirmDialog>,
    );
    const dialog = screen.getByRole('dialog');
    fireEvent(dialog, new Event('cancel', { cancelable: true }));
    expect(onClose).toHaveBeenCalledTimes(1);
  });
});
