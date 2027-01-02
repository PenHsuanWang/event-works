import { useEffect, useRef, type ReactNode } from 'react';
import { NavLink, Outlet, useLocation } from 'react-router';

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
  const { pathname } = useLocation();
  const mainRef = useRef<HTMLElement | null>(null);
  const firstMountRef = useRef(true);

  useEffect(() => {
    if (firstMountRef.current) {
      firstMountRef.current = false;
      return;
    }
    mainRef.current?.focus();
  }, [pathname]);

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
              <NavLink to={item.to} className="ew-nav-link">
                {item.label}
              </NavLink>
            </li>
          ))}
        </ul>
      </nav>
      <main id="main-content" ref={mainRef} className="ew-main" tabIndex={-1}>
        <Outlet />
      </main>
    </div>
  );
}
