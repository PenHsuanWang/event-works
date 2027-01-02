import { NavLink, Outlet } from 'react-router';
import type { ReactNode } from 'react';

export interface AppShellProps {
  environmentLabel?: string;
  topbarRight?: ReactNode;
}

const NAV_ITEMS = [
  { to: '/overview', label: 'Overview' },
  { to: '/pipelines', label: 'Pipelines' },
  { to: '/jobs', label: 'Jobs' },
  { to: '/publications', label: 'Publications' },
  { to: '/runtime', label: 'Runtime Health' },
] as const;

export function AppShell({ environmentLabel, topbarRight }: AppShellProps) {
  return (
    <div className="ew-shell">
      <a className="ew-skip-link" href="#main-content">
        Skip to main content
      </a>
      <header className="ew-topbar">
        <div className="ew-brand">
          <span>EventWorks Operations</span>
          {environmentLabel && <span className="ew-env-pill">{environmentLabel}</span>}
        </div>
        <div className="ew-row-actions">{topbarRight}</div>
      </header>
      <nav className="ew-sidebar" aria-label="Primary navigation">
        <ul className="ew-nav-list">
          {NAV_ITEMS.map((item) => (
            <li key={item.to}>
              <NavLink
                to={item.to}
                className="ew-nav-link"
                aria-current={undefined}
              >
                {item.label}
              </NavLink>
            </li>
          ))}
        </ul>
      </nav>
      <main id="main-content" className="ew-main" tabIndex={-1}>
        <Outlet />
      </main>
    </div>
  );
}
