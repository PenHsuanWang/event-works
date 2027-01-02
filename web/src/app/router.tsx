import { Navigate, Route, Routes } from 'react-router';
import { AppShell } from './AppShell';

function PlaceholderView({ title }: { title: string }) {
  return (
    <section>
      <div className="ew-page-header">
        <div>
          <h1 className="ew-page-title">{title}</h1>
          <p className="ew-page-subtitle">EventWorks Operations Portal view</p>
        </div>
      </div>
    </section>
  );
}

export function AppRoutes({ environmentLabel }: { environmentLabel?: string }) {
  return (
    <Routes>
      <Route element={<AppShell environmentLabel={environmentLabel} />}>
        <Route path="/" element={<Navigate to="/overview" replace />} />
        <Route path="/overview" element={<PlaceholderView title="Overview" />} />
        <Route path="/pipelines" element={<PlaceholderView title="Pipelines" />} />
        <Route path="/jobs" element={<PlaceholderView title="Jobs" />} />
        <Route path="/jobs/:jobId" element={<PlaceholderView title="Job Detail" />} />
        <Route path="/publications" element={<PlaceholderView title="Publications" />} />
        <Route path="/publications/:eventId" element={<PlaceholderView title="Publication Detail" />} />
        <Route path="/runtime" element={<PlaceholderView title="Runtime Health" />} />
        <Route path="*" element={<Navigate to="/overview" replace />} />
      </Route>
    </Routes>
  );
}
