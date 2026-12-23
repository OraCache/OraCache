import { useEffect, useState } from 'react';
import { Link, Navigate, NavLink, Route, Routes, useLocation } from 'react-router';
import {
  ArrowLeftRight, Box, ChartNoAxesCombined, ChevronRight, CircleHelp, CodeXml, Database, Globe2,
  House, Layers3, ListChecks, Monitor, Moon, Network, PanelLeftClose, PanelLeftOpen, Server, Settings, Sun, Terminal,
} from 'lucide-react';
import { useQuery } from './api';
import type { Config, Snapshot } from './api';
import { OverviewPage, RegionsPage, TopologyPage } from './cluster';
import { DataPage } from './data';
import { BenchmarkPage } from './benchmark';
import { InfrastructurePage, LogsPage, ServicesPage } from './infrastructure';
import { NodesPage, OperationsPage } from './nodes';
import { GrafanaPage, GRPCPage, ReplicationPage, SettingsPage } from './system';
import type { Theme } from './system';
import { Badge, clock, GrafanaLink, health, Problem } from './ui';

const sections = [
  { title: 'Cluster', items: [
    { to: '/overview', title: 'Overview', icon: House }, { to: '/topology', title: 'Topology', icon: Network },
    { to: '/regions', title: 'Regions', icon: Globe2 }, { to: '/nodes', title: 'Nodes', icon: Server },
    { to: '/shards', title: 'Shards', icon: Layers3 }, { to: '/replication', title: 'Replication', icon: ArrowLeftRight },
  ] },
  { title: 'Infrastructure', items: [
    { to: '/containers', title: 'Containers', icon: Box }, { to: '/services', title: 'Services & Components', icon: Network },
    { to: '/operations', title: 'Operations & Activity', icon: ListChecks },
  ] },
  { title: 'Developer Tools', items: [
    { to: '/data', title: 'Data Explorer', icon: Database }, { to: '/grpc', title: 'gRPC API Explorer', icon: CodeXml },
    { to: '/api-docs', title: 'API Documentation', icon: CircleHelp },
    { to: '/benchmark', title: 'Cache Benchmark', icon: ChartNoAxesCombined },
  ] },
  { title: 'Observability', items: [
    { to: '/grafana', title: 'Grafana', icon: ChartNoAxesCombined }, { to: '/logs', title: 'Container Logs', icon: Terminal },
  ] },
  { title: 'System', items: [{ to: '/settings', title: 'Settings', icon: Settings }] },
] as const;

function initialTheme(): Theme {
  const saved = localStorage.getItem('oracache-theme');
  return saved === 'light' || saved === 'system' ? saved : 'dark';
}
export function App() {
  const connection = useQuery<Config>('/config');
  const observed = useQuery<Snapshot>('/snapshot', 4000);
  const [theme, setTheme] = useState<Theme>(initialTheme);
  const [collapsed, setCollapsed] = useState(() => localStorage.getItem('oracache-sidebar') === 'collapsed');
  const location = useLocation();
  const nav = sections.flatMap(section => [...section.items]).find(item => item.to === location.pathname);
  const props = { config: connection.data, snapshot: observed.data };
  const status = health(observed.data);
  const ThemeIcon = theme === 'dark' ? Moon : theme === 'light' ? Sun : Monitor;
  useEffect(() => {
    const query = window.matchMedia('(prefers-color-scheme: dark)');
    const apply = () => { document.documentElement.dataset.theme = theme === 'system' ? (query.matches ? 'dark' : 'light') : theme; };
    apply();
    query.addEventListener('change', apply);
    localStorage.setItem('oracache-theme', theme);
    return () => query.removeEventListener('change', apply);
  }, [theme]);
  useEffect(() => {
    document.title = `${nav?.title ?? 'Console'} · OraCache`;
  }, [nav?.title]);
  return <div className={`shell ${collapsed ? 'collapsed' : ''}`}>
    <a className="skip-link" href="#main">Skip to content</a>
    <aside className="sidebar">
      <Link to="/overview" className="brand" aria-label="OraCache overview">
        <img src="/logo.svg" alt="" width="34" height="34" /><span><strong>Ora<span>Cache</span></strong><small>Management Console</small></span>
      </Link>
      <nav aria-label="Primary navigation">{sections.map(section => <div className="nav-group" key={section.title}>
        <h2>{section.title}</h2>
        {section.items.map(({ to, title, icon: Icon }) => <NavLink key={to} to={to} title={collapsed ? title : undefined} aria-label={title}>
          <Icon size={17} strokeWidth={1.8} /><span>{title}</span></NavLink>)}
      </div>)}</nav>
      <div className="sidebar-foot"><span>Console {connection.data?.version ?? '—'}</span><Badge label={status} /></div>
    </aside>
    <div className="shell-body">
      <header className="topbar">
        <button className="icon-button bare" aria-label={collapsed ? 'Expand sidebar' : 'Collapse sidebar'} onClick={() => {
          localStorage.setItem('oracache-sidebar', collapsed ? 'expanded' : 'collapsed'); setCollapsed(!collapsed);
        }}>{collapsed ? <PanelLeftOpen size={19} /> : <PanelLeftClose size={19} />}</button>
        <div className="crumb"><House size={15} /><ChevronRight size={13} /><span>{nav?.title ?? (location.pathname === '/profiles' ? 'Connection Profiles' : 'Overview')}</span></div>
        <div className="top-actions">
          <Link to="/profiles" className="profile-button"><span className="dot orange" />{connection.data?.profile ?? 'Local Docker'}</Link>
          <span className="top-status"><Badge label={status} /></span>
          <GrafanaLink config={connection.data} />
          <Link to="/grpc" className="button"><CodeXml size={16} /><span>gRPC UI</span></Link>
          <button className="icon-button" title={`Theme: ${theme}`} aria-label="Cycle theme"
            onClick={() => setTheme(theme === 'dark' ? 'light' : theme === 'light' ? 'system' : 'dark')}><ThemeIcon size={17} /></button>
        </div>
      </header>
      <main id="main" className="main" tabIndex={-1}>
        {(connection.error || observed.error) && <Problem>Console connection failed. {connection.error || observed.error}</Problem>}
        <Routes>
          <Route path="/" element={<Navigate to="/overview" replace />} />
          <Route path="/overview" element={<OverviewPage {...props} />} />
          <Route path="/topology" element={<TopologyPage {...props} />} />
          <Route path="/regions" element={<RegionsPage {...props} />} />
          <Route path="/nodes" element={<NodesPage {...props} />} />
          <Route path="/shards" element={<RegionsPage {...props} shards />} />
          <Route path="/replication" element={<ReplicationPage {...props} />} />
          <Route path="/containers" element={<InfrastructurePage {...props} />} />
          <Route path="/services" element={<ServicesPage {...props} />} />
          <Route path="/operations" element={<OperationsPage {...props} />} />
          <Route path="/data" element={<DataPage {...props} />} />
          <Route path="/benchmark" element={<BenchmarkPage config={connection.data} />} />
          <Route path="/grpc" element={<GRPCPage {...props} />} />
          <Route path="/api-docs" element={<GRPCPage {...props} documentation />} />
          <Route path="/grafana" element={<GrafanaPage {...props} />} />
          <Route path="/logs" element={<LogsPage {...props} />} />
          <Route path="/settings" element={<SettingsPage {...props} theme={theme} changeTheme={setTheme} />} />
          <Route path="/profiles" element={<SettingsPage {...props} theme={theme} changeTheme={setTheme} profiles />} />
          <Route path="*" element={<Navigate to="/overview" replace />} />
        </Routes>
        <footer className="statusbar">
          <span><Server size={14} />Control Plane <strong>{observed.data?.control ?? 'connecting'}</strong></span>
          <span><Box size={14} />Docker <strong>{observed.data?.docker ?? 'connecting'}</strong></span>
          <span className="status-time">Last refresh <strong>{clock(observed.data?.at)}</strong></span>
        </footer>
      </main>
    </div>
  </div>;
}
