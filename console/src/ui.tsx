import type { ReactNode } from 'react';
import { CircleAlert, CircleCheck, CircleDot, Clock3, ExternalLink, MinusCircle } from 'lucide-react';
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
  return <div className="problem" role="alert"><CircleAlert size={16} /><span>{typeof children === 'string' ? problemText(children, lang) : children}</span></div>;
}
export function Details({ rows }: { rows: readonly (readonly [string, ReactNode])[] }) {
  return <dl className="details">{rows.map(([label, value]) => <div key={label}><dt>{label}</dt><dd>{value ?? '—'}</dd></div>)}</dl>;
}
export function Table({ heads, children }: { heads: readonly string[]; children: ReactNode }) {
  return <div className="table-wrap"><table><thead><tr>{heads.map(item => <th key={item} scope="col">{item}</th>)}</tr></thead><tbody>{children}</tbody></table></div>;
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
  if (snapshot.control !== 'connected') return snapshot.config === null ? 'Unavailable' : 'Stale';
  const groups = snapshot.config?.partitions ?? [];
  if (groups.length === 0 || groups.some(group => !group.readable) || !groups.some(group => group.writable)) return 'Degraded';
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
