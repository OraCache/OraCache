import { lazy, Suspense, useEffect, useRef, useState } from 'react';
import { Link, Navigate, NavLink, Route, Routes, useLocation } from 'react-router';
import {
  ArrowLeftRight, Box, ChartNoAxesCombined, ChevronRight, CircleHelp, CodeXml, Database, Globe2,
  House, Languages, Layers3, ListChecks, Menu, Monitor, Moon, Network, PanelLeftClose, PanelLeftOpen, Server, Settings, Sun, Terminal, X,
} from 'lucide-react';
import { displayedControl, useQuery } from './api';
import type { Config, Snapshot } from './api';
import { OverviewPage, RegionsPage, TopologyPage } from './cluster';
import { DataPage } from './data';
import { InfrastructurePage, LogsPage, ServicesPage } from './infrastructure';
import { NodesPage, OperationsPage } from './nodes';
import { GrafanaPage, GRPCPage, ReplicationPage, SettingsPage } from './system';
import type { Theme } from './system';
import { Badge, clock, GrafanaLink, health, Problem } from './ui';
import { profileNameText, statusText, useI18n } from './i18n';

// The measurement workbench has its own charts, forms and stylesheet.
// Load it only upon entering the route; normal cluster inspection stays small.
const BenchmarkPage = lazy(() => import('./benchmark').then(module => ({ default: module.BenchmarkPage })));

const sections = [
  { title: 'Cluster', ru: 'Кластер', items: [
    { to: '/overview', title: 'Overview', ru: 'Обзор', icon: House }, { to: '/topology', title: 'Topology', ru: 'Топология', icon: Network },
    { to: '/regions', title: 'Regions', ru: 'Регионы', icon: Globe2 }, { to: '/nodes', title: 'Nodes', ru: 'Узлы', icon: Server },
    { to: '/shards', title: 'Shards', ru: 'Шарды', icon: Layers3 }, { to: '/replication', title: 'Replication', ru: 'Репликация', icon: ArrowLeftRight },
  ] },
  { title: 'Infrastructure', ru: 'Инфраструктура', items: [
    { to: '/containers', title: 'Containers', ru: 'Контейнеры', icon: Box }, { to: '/services', title: 'Services & Components', ru: 'Сервисы и компоненты', icon: Network },
    { to: '/operations', title: 'Operations & Activity', ru: 'Операции и события', icon: ListChecks },
  ] },
  { title: 'Developer Tools', ru: 'Инструменты разработчика', items: [
    { to: '/data', title: 'Data Explorer', ru: 'Данные кэша', icon: Database }, { to: '/grpc', title: 'gRPC API Explorer', ru: 'Обозреватель gRPC API', icon: CodeXml },
    { to: '/api-docs', title: 'API Documentation', ru: 'Документация API', icon: CircleHelp },
    { to: '/benchmark', title: 'Cache Benchmark', ru: 'Тест кэша', icon: ChartNoAxesCombined },
  ] },
  { title: 'Observability', ru: 'Наблюдаемость', items: [
    { to: '/grafana', title: 'Grafana', ru: 'Grafana', icon: ChartNoAxesCombined }, { to: '/logs', title: 'Container Logs', ru: 'Логи контейнеров', icon: Terminal },
  ] },
  { title: 'System', ru: 'Система', items: [{ to: '/settings', title: 'Settings', ru: 'Настройки', icon: Settings }] },
] as const;

function Navigation({ onSelect }: { onSelect?: () => void }) {
  const { t } = useI18n();
  return <nav aria-label={t("Primary navigation", "Главное меню")}>{sections.map(section => <div className="nav-group" key={section.title}>
    <h2>{t(section.title, section.ru)}</h2>
    {section.items.map(({ to, title, ru, icon: Icon }) => <NavLink key={to} to={to} title={t(title, ru)} aria-label={t(title, ru)}
      onClick={event => {
        if (event.button === 0 && !event.metaKey && !event.ctrlKey && !event.shiftKey && !event.altKey) onSelect?.();
      }}>
      <Icon aria-hidden="true" size={17} strokeWidth={1.8} /><span>{t(title, ru)}</span></NavLink>)}
  </div>)}</nav>;
}

function initialTheme(): Theme {
  const saved = localStorage.getItem('oracache-theme');
  return saved === 'light' || saved === 'system' ? saved : 'dark';
}
export function App() {
  const { lang, locale, t, setLang } = useI18n();
  const connection = useQuery<Config>('/config');
  const observed = useQuery<Snapshot>('/snapshot', 4000);
  const [theme, setTheme] = useState<Theme>(initialTheme);
  const mobileDialog = useRef<HTMLDialogElement>(null);
  const [mobileOpen, setMobileOpen] = useState(false);
  const [collapsed, setCollapsed] = useState(() => localStorage.getItem('oracache-sidebar') === 'collapsed');
  const location = useLocation();
  const nav = sections.flatMap(section => [...section.items]).find(item => item.to === location.pathname);
  const navTitle = nav ? t(nav.title, nav.ru) : t("Console", "Консоль");
  const profileName = connection.data?.profile ?? "Local Docker";
  const shownProfile = profileNameText(profileName, t);
  const snapshot=observed.error&&observed.data?{...observed.data,observation_stale:true}:observed.data;
  const props = { config: connection.data, snapshot };
  const status = observed.error ? observed.data ? "Stale" : "Unavailable" : health(observed.data);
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
    const media = window.matchMedia('(min-width: 981px)');
    const hide = () => { if (media.matches) mobileDialog.current?.close(); };
    media.addEventListener('change', hide);
    return () => media.removeEventListener('change', hide);
  }, []);
  useEffect(() => {
    document.title = `${navTitle} · OraCache`;
  }, [navTitle]);
  return <div className={`shell ${collapsed ? 'collapsed' : ''}`}>
    <a className="skip-link" href="#main">{t("Skip to content", "Перейти к содержимому")}</a>
    <aside className="sidebar">
      <Link to="/overview" className="brand" aria-label={t("OraCache overview", "Обзор OraCache")}>
        <img src="/logo.svg" alt="" width="34" height="34" /><span><strong>Ora<span>Cache</span></strong><small>{t("Management Console", "Панель управления")}</small></span>
      </Link>
      <Navigation />
      <div className="sidebar-foot"><span>{t("Console", "Консоль")} {connection.data?.version ?? '—'}</span><span title={t('Control Plane topology readiness','Готовность топологии CP')}><span className="status-source">CP</span><Badge label={status}/></span></div>
    </aside>
    <dialog className="mobile-nav-dialog" id="mobile-navigation" ref={mobileDialog} aria-labelledby="mobile-navigation-title" onClose={() => setMobileOpen(false)}
      onClick={event => { if (event.target === event.currentTarget) mobileDialog.current?.close(); }}>
      <div className="mobile-nav-inner">
        <header><img src="/logo.svg" alt="" width="34" height="34"/><div><h2 id="mobile-navigation-title">OraCache</h2><small>{t("Management Console", "Панель управления")}</small></div>
          <button type="button" className="icon-button bare" aria-label={t("Close navigation", "Закрыть меню")} onClick={() => mobileDialog.current?.close()}><X size={21}/></button>
        </header>
        <Link to="/profiles" className="mobile-profile" onClick={() => mobileDialog.current?.close()}><span className="dot orange"/>{shownProfile}<span title={t('Control Plane topology readiness','Готовность топологии CP')}><span className="status-source">CP</span><Badge label={status}/></span></Link>
        <Navigation onSelect={() => mobileDialog.current?.close()}/>
      </div>
    </dialog>
    <div className="shell-body">
      <header className="topbar">
        <button className="icon-button bare desktop-nav-toggle" aria-label={collapsed ? t("Expand sidebar", "Развернуть меню") : t("Collapse sidebar", "Свернуть меню")} onClick={() => {
          localStorage.setItem('oracache-sidebar', collapsed ? 'expanded' : 'collapsed'); setCollapsed(!collapsed);
        }}>{collapsed ? <PanelLeftOpen size={19} /> : <PanelLeftClose size={19} />}</button>
        <button type="button" className="icon-button bare mobile-nav-toggle" aria-label={t("Open navigation", "Открыть меню")} aria-controls="mobile-navigation" aria-expanded={mobileOpen}
          onClick={() => { mobileDialog.current?.showModal(); setMobileOpen(true); }}><Menu size={23}/></button>
        <div className="mobile-title"><img src="/logo.svg" alt="" width="23" height="23"/><strong>OraCache</strong></div>
        <div className="crumb"><House size={15} /><ChevronRight size={13} /><span>{nav ? navTitle : location.pathname === '/profiles' ? t('Connection Profiles','Профили подключения') : t('Overview','Обзор')}</span></div>
        <div className="top-actions">
          <Link to="/profiles" className="profile-button"><span className="dot orange" />{shownProfile}</Link>
          <span className="top-status"><span className="status-source" title={t('Control Plane topology readiness','Готовность топологии по данным Control Plane')}>CP</span><Badge label={status} /></span>
          <GrafanaLink config={connection.data} />
          <Link to="/grpc" className="button" aria-label="gRPC UI"><CodeXml size={16} aria-hidden="true" /><span>gRPC UI</span></Link>
          <button className="language-switch" title={t("Switch to Russian", "Переключить на английский")} aria-label={t("Switch to Russian", "Переключить на английский")} onClick={() => setLang(lang === "en" ? "ru" : "en")}><Languages size={16}/><span>{lang.toUpperCase()}</span></button>
          <button className="icon-button" title={t(`Theme: ${theme}`, `Тема: ${theme === "dark" ? "тёмная" : theme === "light" ? "светлая" : "системная"}`)} aria-label={t("Cycle theme", "Сменить тему")}
            onClick={() => setTheme(theme === 'dark' ? 'light' : theme === 'light' ? 'system' : 'dark')}><ThemeIcon size={17} /></button>
        </div>
      </header>
      <main id="main" className="main" tabIndex={-1}>
        {(connection.error || observed.error) && <Problem>{t("Console connection failed.", "Ошибка подключения консоли.")} {connection.error || observed.error}</Problem>}
        {snapshot?.observation_stale&&<div className="quiet-banner" role="status">{t('Showing the last received snapshot (not live)','Показан последний полученный снимок (не текущие данные)')}: {clock(snapshot.at,locale)}. {t('Membership and routes are not confirmed current.','Актуальность состава и маршрутов не подтверждена.')}</div>}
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
          <Route path="/benchmark" element={<Suspense fallback={<div className="quiet-banner" role="status">{t('Loading benchmark…','Загрузка теста кэша…')}</div>}><BenchmarkPage config={connection.data} /></Suspense>} />
          <Route path="/grpc" element={<GRPCPage {...props} />} />
          <Route path="/api-docs" element={<GRPCPage {...props} documentation />} />
          <Route path="/grafana" element={<GrafanaPage {...props} />} />
          <Route path="/logs" element={<LogsPage {...props} />} />
          <Route path="/settings" element={<SettingsPage {...props} theme={theme} changeTheme={setTheme} />} />
          <Route path="/profiles" element={<SettingsPage {...props} theme={theme} changeTheme={setTheme} profiles />} />
          <Route path="*" element={<Navigate to="/overview" replace />} />
        </Routes>
        <footer className="statusbar">
          <span><Server size={14} />Control Plane <strong>{statusText(displayedControl(snapshot),lang)}</strong></span>
          <span><Box size={14} />Docker <strong>{statusText(observed.data?.docker ?? 'connecting',lang)}</strong></span>
          <span className="status-time">{t("Last refresh", "Обновлено")} <strong>{clock(observed.data?.at, locale)}</strong></span>
        </footer>
      </main>
    </div>
  </div>;
}
