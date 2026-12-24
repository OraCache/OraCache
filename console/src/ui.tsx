import { freshControl } from './api';
import { useEffect, useRef, useState, type ReactNode } from 'react';
import { ArrowRight, CircleAlert, CircleCheck, CircleDot, Clock3, ExternalLink, Info, MinusCircle } from 'lucide-react';
import type { Config, ObservedEvent, Snapshot } from './api';
import { Link } from 'react-router';
import { problemText, statusText, useI18n } from './i18n';
import type { Language } from './i18n';

export function Badge({ label, tone }: { label: string; tone?: string }) {
  const { lang } = useI18n();
  const kind = tone ?? (/^(connected|ready|running|healthy|leader|hit|ok|completed|deleted|voter)$/i.test(label)
    ? 'good' : /unavailable|failed|conflict|dead|error|miss|not_found|unknown/i.test(label)
      ? 'bad' : /stale|waiting|learner|degraded|starting|stopped|unconfirmed/i.test(label) ? 'warn' : 'neutral');
  const Icon = kind === 'good' ? CircleCheck : kind === 'bad' ? MinusCircle : kind === 'warn' ? CircleAlert : CircleDot;
  return <span className={`badge ${kind}`}><Icon size={12} aria-hidden="true" />{statusText(label, lang)}</span>;
}
export function Panel({ title, icon, action, children, className = '' }: {
  title: ReactNode; icon?: ReactNode; action?: ReactNode; children: ReactNode; className?: string;
}) {
  return <section className={`panel ${className}`}><header className="panel-title">
    <h2>{icon}{title}</h2>{action}</header>{children}</section>;
}
export function Heading({ title, caption, icon, action }: { title: string; caption?: string; icon?: ReactNode; action?: ReactNode }) {
  return <div className="page-heading"><div className="heading-title">{icon && <span className="heading-icon">{icon}</span>}
    <div><h1>{title}</h1>{caption && <p>{caption}</p>}</div></div>{action && <div className="row">{action}</div>}</div>;
}
export function Empty({ children }: { children: ReactNode }) {
  return <div className="empty">{children}</div>;
}
export function Problem({ children }: { children: ReactNode }) {
  const {lang} = useI18n();
  return <div className="problem" role="alert"><CircleAlert size={16} aria-hidden="true" /><span>{typeof children === 'string' ? problemText(children, lang) : children}</span></div>;
}
/** Disabled integration is intentional configuration, not a failed service. */
export function SourceNotice({ source, state, children }: { source: string; state: string | undefined; children?: ReactNode }) {
  const { t } = useI18n();
  if (state === 'connected') return null;
  if (state === 'disabled' || state === 'unmonitored') return <div className="source-notice">
    <Info size={19} aria-hidden="true"/><div><strong>{source} · {t("Not configured", "Не настроено")}</strong><p>{children ?? t("This connection profile does not include that integration.", "Этот источник не входит в текущий профиль подключения.")}</p></div>
    <Link to="/profiles">{t("Profile settings", "Профиль подключения")}<ArrowRight size={14} aria-hidden="true"/></Link>
  </div>;
  if (state === undefined || state === 'connecting') return <div className="quiet-banner" role="status">{t("Connecting to", "Подключение к")} {source}…</div>;
  return <Problem>{source}: <Badge label={state}/>. {t("Check the configured connection and service.", "Проверьте подключение и состояние сервиса.")}</Problem>;
}
export function Details({ rows }: { rows: readonly (readonly [string, ReactNode])[] }) {
  return <dl className="details">{rows.map(([label, value]) => <div key={label}><dt>{label}</dt><dd>{value ?? '—'}</dd></div>)}</dl>;
}
export function Table({ heads, children, label }: { heads: readonly string[]; children: ReactNode; label?:string }) {
  const { t } = useI18n();
  const container = useRef<HTMLDivElement>(null);
  const [overflow, setOverflow] = useState(false);
  useEffect(() => {
    const element = container.current;
    const table = element?.querySelector('table');
    if (!element || !table) return;
    const measure = () => setOverflow(element.scrollWidth > element.clientWidth + 2);
    const resize = new ResizeObserver(measure);
    resize.observe(element);
    resize.observe(table);
    measure();
    return () => resize.disconnect();
  }, []);
  return <>{overflow && <div className="table-scroll-hint"><ArrowRight size={13} aria-hidden="true"/>{t("Scroll for more columns", "Прокрутите для остальных столбцов")}</div>}
    <div className="table-wrap" ref={container} data-columns={heads.length} tabIndex={overflow ? 0 : undefined}
      role={overflow ? "region" : undefined} aria-label={overflow ? label??t("Scrollable data table", "Прокручиваемая таблица данных") : undefined}>
      <table aria-label={label}><thead><tr>{heads.map(item => <th key={item} scope="col">{item}</th>)}</tr></thead><tbody>{children}</tbody></table>
    </div></>;
}
export function Activity({ events, compact = false }: { events: readonly ObservedEvent[]; compact?: boolean }) {
  const {t, lang, locale} = useI18n();
  return <Panel title={compact ? t('Recent Events','Последние события') : t('Observed changes','Наблюдаемые изменения')} icon={<Clock3 size={17} />} action={compact && <Link to="/operations">{t("View all","Все события")}</Link>}>
    {events.length === 0 ? <Empty>{t("Waiting for changes in the cluster.", "Ожидаем изменений в кластере.")}</Empty> : <ul className="timeline">
      {events.slice(0, compact ? 5 : 80).map((item, i) => <li key={`${item.at}-${i}`}><span className="event-marker" />
        <div><strong>{eventTitle(item.title, lang)}</strong><small>{eventTitle(item.detail, lang)}{!compact && ` · ${item.source}`}</small></div><time dateTime={item.at}>{clock(item.at, locale)}</time>
      </li>)}</ul>}
  </Panel>;
}
function eventTitle(value: string, lang: Language): string {
  if (lang === 'en') return value;
  const titles: Record<string,string> = {
    'Connection status changed': 'Изменилось состояние подключения',
    'Container discovered': 'Обнаружен контейнер',
    'Container disappeared': 'Контейнер исчез',
    'Raft leader changed': 'Лидер Raft сменился',
    'Membership confirmed': 'Состав группы подтверждён',
  };
  if (titles[value]) return titles[value];
  for (const prefix of ['Control Plane ', 'Docker ', 'Container ']) {
    if (value.startsWith(prefix)) {
      const state = value.slice(prefix.length), translated = statusText(state, lang);
      if (state !== translated) return `${prefix === 'Container ' ? 'Контейнер: ' : prefix}${translated}`;
    }
  }
  return value;
}
export function clock(at: string | undefined, locale?: string): string {
  if (!at || at.startsWith('0001-')) return '—';
  return new Date(at).toLocaleTimeString(locale, { hour: '2-digit', minute: '2-digit', second: '2-digit' });
}
export function bytes(size: number | string | null | undefined, locale?: string): string {
  if (size === undefined || size === null) return '—';
  const value = Number(size);
  if (value < 1024) return `${value} B`;
  if (value < 1048576) return `${locale ? (value / 1024).toLocaleString(locale, {minimumFractionDigits: 1, maximumFractionDigits: 1}) : (value / 1024).toFixed(1)} KiB`;
  return `${locale ? (value / 1048576).toLocaleString(locale, {minimumFractionDigits: 1, maximumFractionDigits: 1}) : (value / 1048576).toFixed(1)} MiB`;
}
export function health(snapshot: Snapshot | undefined): string {
  if (snapshot === undefined || snapshot.control === 'connecting') return 'Connecting';
  if (!freshControl(snapshot)) return snapshot.config === null ? 'Unavailable' : 'Stale';
  const groups = snapshot.config?.partitions ?? [];
  const regions = snapshot.config?.regions ?? [];
  const masters = regions.filter(region => region.role === 'REGION_ROLE_MASTER');
  const expected = snapshot.config?.partition_count;
  if (groups.length === 0 || groups.some(group => !group.readable) || masters.length !== 1) return 'Degraded';
  if (expected !== undefined && expected > 0 && regions.some(region =>
    new Set(groups.filter(group => group.region === region.region_id).map(group => group.partition_id ?? 0)).size !== expected)) return 'Degraded';
  const masterGroups = groups.filter(group => group.region === masters[0]?.region_id);
  if (!masterGroups.length || masterGroups.some(group => !group.writable)) return 'Degraded';
  return 'Healthy';
}
export function GrafanaLink({ config, region, partition, node, label = 'Open Grafana' }: {
  config: Config | undefined; region?: string; partition?: number; node?: string; label?: string;
}) {
  const {t} = useI18n();
  if (!config?.grafana) return null;
  const base = config.grafana.replace(/\/$/, '');
  const url = new URL(base + (region ? '/d/oracache-console-raft/raft-inspector' : '/d/oracache-mvp/oracache-mvp'));
  if (region) url.searchParams.set('var-region', region);
  if (partition !== undefined) url.searchParams.set('var-partition', String(partition));
  if (node) url.searchParams.set('var-node', node);
  return <a className="button subtle" href={url.toString()} target="_blank" rel="noreferrer">{label === "Open Grafana" ? t("Open Grafana", "Открыть Grafana") : label}<ExternalLink size={14} /></a>;
}
