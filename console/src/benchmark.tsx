import { useEffect, useRef, useState } from 'react';
import { ArrowDownUp, ArrowRight, BarChart3, Database, Layers3, Play, Search, Server, Network, Monitor } from 'lucide-react';
import { api, message, send } from './api';
import type { Config } from './api';
import { Badge, Empty, Heading, Panel, Problem, Table } from './ui';
import { problemText, useI18n } from './i18n';
import './benchmark.css';

type Mode = 'direct' | 'cold' | 'warm';
type View = 'basic' | 'overview';
export interface NetworkSettings { client_rtt_ms: number; cache_rtt_ms: number; db_rtt_ms: number }
interface Settings { requests: number; concurrency: number; rps: number; seed: number; view: View; network?: NetworkSettings }
export const localNetwork: NetworkSettings = {client_rtt_ms:0,cache_rtt_ms:0,db_rtt_ms:0};
export const networkPresets = {
  local: localNetwork,
  regional: {client_rtt_ms:20,cache_rtt_ms:4,db_rtt_ms:40},
  remote_db: {client_rtt_ms:4,cache_rtt_ms:4,db_rtt_ms:60},
  cross_region: {client_rtt_ms:40,cache_rtt_ms:80,db_rtt_ms:120},
} as const;
type NetworkPreset = keyof typeof networkPresets;
export function selectedPreset(network: NetworkSettings): NetworkPreset | 'custom' {
  return (Object.keys(networkPresets) as NetworkPreset[]).find(key=>Object.entries(networkPresets[key]).every(([k,v])=>network[k as keyof NetworkSettings]===v)) ?? 'custom';
}
export const validNetwork = (network: NetworkSettings) => Object.values(network).every(value=>Number.isInteger(value) && value>=0 && value<=200);

type Translate = (en: string, ru: string) => string;
const english: Translate = (en) => en;
const viewName = (view: View | undefined, t: Translate) => view === 'overview' ? t('Profile overview', 'Расширенный профиль') : t('Basic profile', 'Базовый профиль');
const modeName = (mode: Mode, t: Translate) => mode === 'direct' ? t('Direct', 'Напрямую') : mode === 'cold' ? t('Cold cache', 'Холодный кэш') : t('Warm cache', 'Прогретый кэш');
const stateName = (state: string, t: Translate) => ({
  idle: t('idle', 'готов'), waiting: t('waiting', 'ожидание'), running: t('running', 'выполняется'), starting: t('starting', 'запуск'),
  done: t('done', 'завершено'), error: t('error', 'ошибка'),
} as Record<string, string>)[state] ?? state;
const phaseName = (phase: string, t: Translate) => phase === 'warming_db' ? t('Preparing database', 'Подготовка базы данных') :
  phase === 'direct' || phase === 'cold' || phase === 'warm' ? modeName(phase, t) : stateName(phase, t);
const sourceName = (source: string, t: Translate) => ({ direct:t('direct','напрямую'), miss:t('miss','промах MISS'), hit:t('hit','попадание HIT'), unknown:t('unknown','неизвестно') } as Record<string,string>)[source] ?? source;
export interface Result {
  mode: Mode; requests: number; success: number; errors: number;
  duration_ms: number; rps: number; p50_ms: number; p95_ms: number; p99_ms: number;
  db_selects: number; pg_selects: number; hits: number; misses: number; hit_rate: number;
}
export interface LiveMeasurement { mode: Mode; completed: number; success: number; errors: number; elapsed_ms: number; rps: number; p95_ms: number; hits?: number; misses?: number; db_selects?: number }
export interface Run {
  state: 'idle' | 'running' | 'done' | 'error'; phase: string; completed: number; total: number;
  settings: Settings; results: Result[] | null; error?: string; live?: LiveMeasurement;
}
const defaultSettings: Settings = { requests: 1000, concurrency: 8, rps: 200, seed: 42, view: 'overview', network:localNetwork };
const controls = [
  { key: 'requests', title: 'Requests / phase', ru: 'Запросов за этап', min: 100, max: 5000 },
  { key: 'concurrency', title: 'Concurrent clients', ru: 'Параллельных клиентов', min: 1, max: 32 },
  { key: 'rps', title: 'Target requests/s', ru: 'Целевых запросов/с', min: 20, max: 500 },
  { key: 'seed', title: 'Trace seed', ru: 'Seed последовательности', min: 1, max: 2147483647 },
] as const;
const phases = [
  { mode: 'direct', number: '01', description: 'PostgreSQL only', ru: 'Только PostgreSQL' },
  { mode: 'cold', number: '02', description: 'Fresh namespace', ru: 'Пустое пространство ключей' },
  { mode: 'warm', number: '03', description: 'Replay populated keys', ru: 'Повтор тех же ключей' },
] as const;
const format = (locale: string) => (n: number, precision = 0) => n.toLocaleString(locale, { maximumFractionDigits: precision, minimumFractionDigits: precision });
const qps = (r: Result) => r.duration_ms > 0 ? r.pg_selects * 1000 / r.duration_ms : 0;
export function resultWarnings(results: Result[], t: Translate = english): string[] {
  const warnings: string[] = [];
  if (results.some(r => r.errors > 0)) warnings.push(t('Some requests failed or returned mismatching data. Latency percentiles cover successful requests only.', 'Часть запросов завершилась ошибкой или вернула несовпадающие данные. Перцентили задержки рассчитаны только по успешным запросам.'));
  if (results.some(r => r.db_selects !== r.pg_selects)) warnings.push(t('Application SELECT count differs from PostgreSQL observations. Other database traffic or measurement errors may affect this run.', 'Число SELECT в приложении отличается от наблюдений PostgreSQL. На результаты могли повлиять другие обращения к БД или ошибки измерения.'));
  const direct = results.find(r => r.mode === 'direct');
  const warm = results.find(r => r.mode === 'warm');
  if (direct && warm && direct.success && warm.success && warm.p95_ms >= direct.p95_ms)
    warnings.push(t('Warm cache was not faster at p95 in this run. Local indexed PostgreSQL reads may be faster than a distributed Raft read; compare database load separately.', 'Прогретый кэш не быстрее по p95 в этом прогоне. Чтение по индексу в локальном PostgreSQL может быть быстрее распределённого чтения Raft; сравнивайте нагрузку на БД отдельно.'));
  return warnings;
}
function ComparisonBars({ results, metric, title, unit }: { results: Result[]; metric: (result: Result) => number; title: string; unit: string }) {
  const { t, locale } = useI18n();
  const fmt = format(locale);
  const max = Math.max(0, ...results.map(metric).filter(Number.isFinite));
  return <div className="benchmark-bars"><h3>{title}</h3>
    {phases.map(phase => {
      const result = results.find(r => r.mode === phase.mode);
      const value = result ? metric(result) : NaN;
      const measured = Number.isFinite(value);
      return <div key={phase.mode} className="benchmark-bar-row">
        <span>{modeName(phase.mode, t)}</span><div className="benchmark-track" aria-hidden="true">
          <div className={`benchmark-fill ${phase.mode}`} style={{ transform: `scaleX(${measured && max ? value / max : 0})` }} />
        </div><strong>{measured ? `${fmt(value, 1)} ${unit}` : '—'}</strong>
      </div>;
    })}
  </div>;
}

export function BenchmarkResults({ results }: { results: Result[] }) {
  const {t, locale} = useI18n();
  const fmt = format(locale);
  const rate = (r: Result) => r.mode === "direct" ? "—" : `${fmt(r.hit_rate * 100, 1)}%`;
  const direct = results.find(r => r.mode === 'direct');
  const warm = results.find(r => r.mode === 'warm');
  const comparable = direct && warm && direct.success === direct.requests && warm.success === warm.requests &&
    direct.db_selects === direct.pg_selects && warm.db_selects === warm.pg_selects && direct.pg_selects > 0;
  return <div className="stack">
    <Panel title={t("Measured results", "Результаты измерений")} icon={<BarChart3 size={17} />}>
      {!results.length ? <Empty>{t("No completed phases yet. Start a comparison to see actual measurements.", "Пока нет завершённых этапов. Запустите сравнение, чтобы получить фактические показатели.")}</Empty> : <div className="benchmark-result-body">
        {comparable && <div className="benchmark-summary">
          <span><Database size={20} /> <strong>{fmt((1 - warm.pg_selects / direct.pg_selects) * 100, 1)}%</strong> {t("fewer PostgreSQL SELECTs · warm vs direct", "меньше запросов SELECT · прогретый кэш против прямого чтения")}</span>
          <span><ArrowDownUp size={20} /> <strong>{fmt(warm.p95_ms, 2)} {t("ms","мс")}</strong> {t("warm p95","p95 прогретого кэша")} · {fmt(direct.p95_ms, 2)} {t("ms direct","мс напрямую")}</span>
        </div>}
        <div className="benchmark-charts">
          <ComparisonBars results={results} metric={r => r.success ? r.p95_ms : NaN} title={t("HTTP latency · p95", "Задержка HTTP · p95")} unit={t("ms","мс")} />
          <ComparisonBars results={results} metric={qps} title={t("PostgreSQL load · SELECTs/s", "Нагрузка PostgreSQL · SELECT/с")} unit={t("/s","/с")} />
        </div>
        <Table heads={[t('Metric','Метрика'), ...phases.map(p => p.number + ' · ' + modeName(p.mode, t))]}>
          {([
            [t('Successful / total', 'Успешные / всего'), (r: Result) => `${fmt(r.success)} / ${fmt(r.requests)}`],
            [t('HTTP p50 (ms)', 'HTTP p50 (мс)'), (r: Result) => r.success ? fmt(r.p50_ms, 2) : '—'],
            [t('HTTP p95 (ms)', 'HTTP p95 (мс)'), (r: Result) => r.success ? fmt(r.p95_ms, 2) : '—'],
            [t('HTTP p99 (ms)', 'HTTP p99 (мс)'), (r: Result) => r.success ? fmt(r.p99_ms, 2) : '—'],
            [t('Actual requests/s', 'Фактических запросов/с'), (r: Result) => fmt(r.rps, 1)],
            [t('PostgreSQL SELECTs', 'SELECT в PostgreSQL'), (r: Result) => fmt(r.pg_selects)],
            [t('App SELECTs', 'SELECT приложения'), (r: Result) => fmt(r.db_selects)],
            [t('PostgreSQL SELECTs/s', 'SELECT в PostgreSQL/с'), (r: Result) => fmt(qps(r), 1)],
            [t('Cache hit rate', 'Доля попаданий в кэш'), rate],
            [t('Cache hits / misses', 'Попадания / промахи'), (r: Result) => r.mode === 'direct' ? '—' : `${fmt(r.hits)} / ${fmt(r.misses)}`],
            [t('Errors / mismatches', 'Ошибки / расхождения'), (r: Result) => fmt(r.errors)],
          ] as const).map(([label, display]) => <tr key={label}><th scope="row">{label}</th>
            {phases.map(p => { const r = results.find(r => r.mode === p.mode); return <td key={p.mode} className="mono">{r ? display(r) : '—'}</td>; })}
          </tr>)}
        </Table>
        <p className="benchmark-note">{t("Full HTTP response latency, measured by the load generator. PostgreSQL counts come from pg_stat_statements; application counts provide an independent check. Lower latency and SELECT rate are better.", "Задержка полного HTTP-ответа измеряется генератором нагрузки. Число SELECT — из pg_stat_statements; счётчик приложения даёт независимую проверку. Меньшая задержка и частота SELECT предпочтительнее.")}</p>
      </div>}
    </Panel>
    {resultWarnings(results, t).map(warning => <Problem key={warning}>{warning}</Problem>)}
  </div>;
}

// A measured sample updates the dial; no value is interpolated from elapsed time.
export function BenchmarkMonitor({ run, starting = false }: { run?: Run; starting?: boolean }) {
  const { t, locale } = useI18n();
  const fmt = format(locale);
  const recent = run?.results?.at(-1);
  const live = run?.state === 'running' ? run.live : undefined;
  const final = run?.state === 'done' ? recent : undefined;
  const sample = live ?? final;
  const target = run?.settings?.rps || defaultSettings.rps;
  const max = Math.max(20, target * 1.25);
  const rotation = -120 + 240 * Math.min(1, (sample?.rps ?? 0) / max);
  const progress = run?.total ? Math.min(100, run.completed / run.total * 100) : 0;
  const p95 = sample && sample.success ? sample.p95_ms : undefined;
  const state = starting ? t('Starting…','Запуск…') : run?.state === 'running' ? phaseName(run.phase,t) : run?.state === 'done' ? t('Final measurement','Итоговое измерение') : t('Awaiting measured data','Ожидание измерений');
  const requestCount = live ? live.completed : final?.requests;
  return <section className="benchmark-monitor" aria-label={t('Measured throughput','Измеренная пропускная способность')}>
    <div className="benchmark-dial-card">
      <div className="benchmark-monitor-label"><span className={`benchmark-live-dot ${live ? 'active' : ''}`} />{live ? t('LIVE MEASUREMENT','ИЗМЕРЕНИЕ В РЕАЛЬНОМ ВРЕМЕНИ') : t('THROUGHPUT','ПРОПУСКНАЯ СПОСОБНОСТЬ')}</div>
      <svg viewBox="0 0 280 200" className="benchmark-dial" aria-hidden="true">
        <path className="benchmark-dial-rail" d="M 48.2 177 A 106 106 0 1 1 231.8 177" fill="none" strokeWidth="9" strokeLinecap="round" />
        {Array.from({length: 25}, (_,i) => <line key={i} x1={140} y1={18} x2={140} y2={i%6===0 ? 31 : 25} transform={`rotate(${-120+i*10} 140 124)`} className={i%6===0 ? "benchmark-tick major" : "benchmark-tick"} />)}
        {sample && <g className="benchmark-needle" style={{ transform: `rotate(${rotation}deg)` }}><path d="M 137 124 L 140 34 L 143 124 Z" /><circle cx="140" cy="124" r="6" /></g>}
        <text x="39" y="193" className="benchmark-gauge-label">0</text><text x="240" y="193" textAnchor="end" className="benchmark-gauge-label">{fmt(max,0)}</text>
      </svg>
      <div className="benchmark-dial-value"><strong key={sample?.rps}>{sample ? fmt(sample.rps,1) : '—'}</strong><span>RPS</span></div>
      <div className="benchmark-monitor-detail">{state}{final && " · " + modeName(final.mode,t)}</div>
    </div>
    <div className="benchmark-live-card">
      <div className="benchmark-current-heading"><h3>{t('Run telemetry','Телеметрия прогона')}</h3><span>{!sample ? t('No latency measured yet','Задержка ещё не измеряется') : t('Actual samples','Фактические данные')}</span></div>
      <div className="benchmark-live-metrics">
        <div><small>{t('Requests completed','Запросов выполнено')}</small><strong key={requestCount}>{requestCount === undefined ? '—' : fmt(requestCount)}</strong></div>
        <div><small>{t('HTTP p95','HTTP p95')}</small><strong key={p95}>{p95 === undefined ? '—' : `${fmt(p95,2)} ${t("ms","мс")}`}</strong></div>
        <div><small>{t('Errors','Ошибки')}</small><strong key={sample?.errors}>{sample ? fmt(sample.errors) : '—'}</strong></div>
      </div>
      <div className="benchmark-progress-line"><span>{t('Overall progress','Общий прогресс')}</span><strong>{run?.total ? fmt(progress,0)+'%' : '—'}</strong></div>
      <div className="benchmark-progress-track" role="progressbar" aria-label={t('Overall benchmark progress','Общий прогресс тестирования')} aria-valuemin={0} aria-valuemax={100} aria-valuenow={progress}><div style={{transform:`scaleX(${progress/100})`}} /></div>
      <div className="benchmark-phase-status">{phases.map(p => {const completed=run?.results?.some(result => result.mode===p.mode); const current=run?.state==='running' && run.phase===p.mode; return <div key={p.mode} className={`benchmark-phase-chip ${completed ? 'complete' : current ? 'current' : ''}`}><span>{p.number}</span><div><strong>{modeName(p.mode,t)}</strong><small>{completed?t('Measured','Измерено'):current?t('Measuring','Измерение'):t('Pending','Ожидает')}</small></div></div>;})}</div>
    </div>
  </section>;
}

// Counts describe the current measured phase only. Dots illustrate paths that
// had observed traffic, not individual network requests or ICMP measurements.
export function NetworkDiagram({network, change, disabled = false, run}: {network:NetworkSettings; change:(value:NetworkSettings)=>void; disabled?:boolean; run?:Run}) {
  const {t, locale} = useI18n();
  const fmt = format(locale);
  const [custom, setCustom] = useState(false);
  const preset = custom ? "custom" : selectedPreset(network);
  const [motion, setMotion] = useState(true);
  const live = run?.state === 'running' ? run.live : undefined;
  const applied = run?.state === 'running' ? run.settings.network ?? localNetwork : network;
  const activeTraffic = (kind:keyof NetworkSettings) => kind==='client_rtt_ms' ? (live?.completed ?? 0) : kind==='cache_rtt_ms' ? (live?.mode === 'direct' ? 0 : (live?.hits ?? 0)+(live?.misses ?? 0)) : (live?.db_selects ?? 0);
  const link = (kind:keyof NetworkSettings, label:string, countLabel:string) => {
    const count=activeTraffic(kind);
    return <div className={`benchmark-net-link ${kind}`} key={kind}>
      <label>{label}<input type="number" min={0} max={200} required step={1} value={Number.isNaN(applied[kind]) ? '' : applied[kind]} disabled={disabled}
        onChange={event=>{setCustom(true);change({...network,[kind]:event.target.valueAsNumber});}}/><span>{t('ms RTT','мс RTT')}</span></label>
      <div className={`benchmark-link-rail ${live && count>0?'traffic':''}`} data-link={kind} aria-hidden="true"><div className="benchmark-link-spine"/><ArrowRight size={17} aria-hidden="true"/>{live && count>0 && motion && <span className="benchmark-packet-track"><span className="benchmark-packet"/></span>}</div>
      <small>{live ? `${fmt(count)} ${countLabel}` : t('No measured traffic','Нет измеренного трафика')}</small>
    </div>;
  };
  return <section className="benchmark-network">
    <div className="benchmark-network-head"><div><h3>{t('Network latency per link','Сетевая задержка по связям')}</h3><p>{t('Added round-trip delay, split across both directions by a network proxy. These are configured examples, not measured ping.','Добавленная задержка в обе стороны, разделённая между двумя направлениями сетевым прокси. Это заданные значения, а не измеренный ping.')}</p></div>
      <label>{t('Network scenario','Сетевой сценарий')}<select value={preset} disabled={disabled} onChange={e=>{const key=e.target.value as NetworkPreset|'custom';if(key==='custom'){setCustom(true);}else{setCustom(false);change({...networkPresets[key]});}}}>
        <option value="local">{t('Local · 0 / 0 / 0','Локальный · 0 / 0 / 0')}</option>
        <option value="regional">{t('Regional example · 20 / 4 / 40','Пример региона · 20 / 4 / 40')}</option>
        <option value="remote_db">{t('Remote database · 4 / 4 / 60','Удалённая БД · 4 / 4 / 60')}</option>
        <option value="cross_region">{t('Cross-region example · 40 / 80 / 120','Межрегиональный пример · 40 / 80 / 120')}</option>
        <option value="custom">{t('Custom','Вручную')}</option>
      </select></label><button type="button" disabled={disabled||preset==='local'} onClick={()=>{setCustom(false);change({...localNetwork});}}>{t('Reset to zero','Сбросить задержки')}</button></div>
    <div className="benchmark-net-motion"><button type="button" className="bare" aria-pressed={!motion} onClick={()=>setMotion(value=>!value)}>{motion ? t("Pause flow animation", "Приостановить анимацию") : t("Resume flow animation", "Возобновить анимацию")}</button></div><div className="benchmark-net-grid">
      <div className="benchmark-net-node net-client"><Monitor size={21}/><strong>{t('Client / load generator','Клиент / генератор')}</strong><small>HTTP</small></div>
      {link('client_rtt_ms',t('Client ↔ profiles','Клиент ↔ профили'),t('completed requests','выполненных запросов'))}
      <div className="benchmark-net-node net-profiles"><Server size={21}/><strong>{t('Profile service','Сервис профилей')}</strong><small>{t('Go · HTTP API','Go · HTTP API')}</small></div>
      {link('cache_rtt_ms',t('Profiles ↔ cache','Профили ↔ кэш'),t('cache read outcomes','исходов чтения из кэша'))}
      <div className="benchmark-net-node net-cache"><Layers3 size={21}/><strong>OraCache</strong><small>Gateway · Raft</small></div>
      {link('db_rtt_ms',t('Profiles ↔ database','Профили ↔ БД'),t('observed SELECTs','наблюдаемых SELECT'))}
      <div className="benchmark-net-node net-db"><Database size={21}/><strong>PostgreSQL</strong><small>SQL</small></div>
    </div>
    <p className="benchmark-network-foot"><Network size={15}/>{live ? t('Flow is illustrative, based on cumulative measured outcomes; dots are not individual packets.','Поток показан условно по накопленным наблюдаемым ответам; точки не являются отдельными пакетами.') : t('Configure the draft for the next run. Traffic is shown only during a measured phase.','Настройте следующий прогон. Поток показывается только на этапе измерения.')}</p>
  </section>;
}
export function AppliedNetwork({run}:{run:Run}) {
  const {t}=useI18n();
  const n=run.settings.network ?? localNetwork;
  return <div className="benchmark-applied"><strong>{t('Selected RTT for this run','Заданные RTT этого прогона')}:</strong> <span>{t('Client','Клиент')} {n.client_rtt_ms} {t('ms','мс')}</span><span>{t('Cache','Кэш')} {n.cache_rtt_ms} {t('ms','мс')}</span><span>{t('Database','БД')} {n.db_rtt_ms} {t('ms','мс')}</span></div>;
}

export function BenchmarkPage({ config }: { config?: Config }) {
  const { t, lang } = useI18n();
  const [settings, setSettings] = useState<Settings>(defaultSettings);
  const [run, setRun] = useState<Run>();
  const [error, setError] = useState('');
  const [startError, setStartError] = useState('');
  const [starting, setStarting] = useState(false);
  const requestEpoch = useRef(0);
  const [profileID, setProfileID] = useState(1);
  const [profileView, setProfileView] = useState<View>('overview');
  const [mode, setMode] = useState<'direct' | 'cache'>('cache');
  const [reading, setReading] = useState(false);
  const [profile, setProfile] = useState<{ value: unknown; source: string; selects: string; view: View }>();
  const [profileError, setProfileError] = useState('');
  const active = starting || run?.state === 'running';
  const enabled = config?.benchmark_enabled === true;
  useEffect(() => {
    if (!enabled) return;
    let disposed = false;
    let timer: ReturnType<typeof setTimeout>;
    const controller = new AbortController();
    async function poll() {
      const epoch = requestEpoch.current;
      try {
        const data = await api<Run>('/benchmark/runs/current', { signal: controller.signal });
        if (!disposed && epoch === requestEpoch.current) { setRun(data); setError(''); }
      } catch (e) {
        if (!disposed && epoch === requestEpoch.current) setError(message(e));
      } finally {
        if (!disposed) timer = setTimeout(() => { void poll(); }, 750);
      }
    }
    void poll();
    return () => { disposed = true; controller.abort(); clearTimeout(timer); };
  }, [enabled]);
  async function start() {
    requestEpoch.current++;
    setStarting(true); setStartError('');
    try {
      const data = await send<Run>('/benchmark/runs', settings);
      requestEpoch.current++;
      setRun(data);
    } catch (e) { setStartError(message(e)); }
    finally { setStarting(false); }
  }
  async function inspect() {
    setReading(true); setProfileError(''); setProfile(undefined);
    try {
      const res = await fetch(`/api/v1/benchmark/profiles/${profileID}?mode=${mode}&view=${profileView}`);
      if (!res.ok) {
        const detail = await res.json().catch(() => ({})) as { error?: string };
        throw new Error(detail.error ?? `HTTP ${res.status}`);
      }
      setProfile({ value: await res.json() as unknown, source: res.headers.get('X-Profile-Source') ?? 'unknown', selects: res.headers.get('X-DB-Queries') ?? '—', view: profileView });
    } catch (e) { setProfileError(message(e)); }
    finally { setReading(false); }
  }
  const valid = controls.every(c => Number.isInteger(settings[c.key]) && settings[c.key] >= c.min && settings[c.key] <= c.max) && validNetwork(settings.network ?? localNetwork);
  return <div className="stack benchmark-page">
    <Heading title={t("Cache Benchmark", "Тестирование кэша")} caption={t("Compare real profile reads with and without OraCache.", "Сравните реальные чтения профилей с OraCache и без него.")} icon={<BarChart3 size={24} />} />
    {!enabled ? <Panel title={t("Profile demo environment", "Демонстрационный стенд профилей")}><Empty>{config ? t('Benchmark services are not configured. Launch the profile demo stack to enable this page.', 'Сервисы тестирования не настроены. Запустите демонстрационный стенд профилей.') : t('Waiting for console configuration…', 'Ожидание конфигурации консоли…')}</Empty></Panel> : <>
      <div className="benchmark-roadmap">
        <div className="benchmark-connector"><Layers3 size={19} /><div><strong>{t("Identical workload", "Идентичная нагрузка")}</strong><small>{t("Same profile IDs, seed and HTTP endpoint", "Те же ID профилей, seed и HTTP-метод")}</small></div></div><ArrowRight size={18} />
        {phases.map(p => <div key={p.mode} className={`benchmark-stage ${p.mode}`}><strong>{p.number} · {modeName(p.mode, t)}</strong><small>{t(p.description, p.ru)}</small></div>)}
      </div>
      <div className="benchmark-workspace"><Panel title={t("Run comparison", "Запуск сравнения")} icon={<Play size={16} />} className="benchmark-controls" action={<Badge label={stateName(starting ? "starting" : run?.state ?? "waiting", t)} tone={run?.state === "error" ? "bad" : active ? "warn" : run?.state === "done" ? "good" : "neutral"} />}>
        <form className="benchmark-form" onSubmit={e => { e.preventDefault(); void start(); }}>
          <label className="benchmark-view-control">{t("Workload", "Сценарий нагрузки")}<select value={settings.view} disabled={active} onChange={e => setSettings(s => ({ ...s, view: e.target.value as View }))}><option value="overview">{t("Profile overview", "Расширенный профиль")}</option><option value="basic">{t("Basic profile", "Базовый профиль")}</option></select></label>
          {controls.map(c => <label key={c.key}>{t(c.title, c.ru)}<input type="number" required min={c.min} max={c.max} step={1} value={Number.isNaN(settings[c.key]) ? '' : settings[c.key]} disabled={active}
            onChange={e => setSettings(s => ({ ...s, [c.key]: e.target.valueAsNumber }))} /></label>)}
          <NetworkDiagram network={settings.network ?? localNetwork} run={run} change={network=>setSettings(s=>({...s,network}))} disabled={active}/>
          <button type="submit" className="primary" disabled={!valid || active || reading || !run || !!error}><Play size={16} />{active ? t('Running…', 'Выполняется…') : t('Compare modes', 'Сравнить режимы')}</button>
        </form>
        <p className="benchmark-note">{t("Basic profile: one indexed lookup. Profile overview: profile plus related indexed social connections and activity data. Both use real SQL without artificial delays.", "Базовый профиль: один индексный поиск. Расширенный: профиль, связи и активность по индексам. Оба используют реальные SQL-запросы без искусственной задержки.")}</p>
        <div className="benchmark-run-status" aria-live="polite">
          <span>{starting ? t('Starting comparison…', 'Запуск сравнения…') : run?.state === 'running' ? `${phaseName(run.phase, t)} · ${run.completed} / ${run.total}` : run?.state === 'done' ? t('Comparison complete', 'Сравнение завершено') : run?.state === 'error' ? t('Comparison failed', 'Ошибка сравнения') : t('Ready when the demo services are available.', 'Готово к запуску, когда сервисы доступны.')}</span>
          {!!run && run.state !== 'idle' && <small>{viewName(run.settings.view, t)} · {run.settings.requests} {t("requests per phase","запросов за этап")} · {run.settings.concurrency} {t("concurrent","параллельно")} · {t("target","цель")} {run.settings.rps} RPS · seed {run.settings.seed}</small>}
        </div>
        {error && <Problem>{problemText(error, lang)}</Problem>}
        {startError && <Problem>{problemText(startError, lang)}</Problem>}
        {run?.error && <Problem>{problemText(run.error, lang)}</Problem>}
      </Panel>
      <BenchmarkMonitor run={run} starting={starting} /></div>
      {!!run && run.state !== "idle" && <AppliedNetwork run={run}/>}
      <BenchmarkResults results={run?.results ?? []} />
      <Panel title={t("Inspect a profile", "Просмотр профиля")} icon={<Search size={16} />} action={profile && <Badge label={sourceName(profile.source,t)} tone={profile.source === "hit" ? "good" : "neutral"} />}>
        <form className="benchmark-profile" onSubmit={e => { e.preventDefault(); void inspect(); }}>
          <label>{t("Profile ID", "ID профиля")}<input type="number" min={1} max={10000} required value={Number.isNaN(profileID) ? '' : profileID} disabled={active || reading} onChange={e => setProfileID(e.target.valueAsNumber)} /></label>
          <label>{t("Profile view", "Вид профиля")}<select value={profileView} disabled={active || reading} onChange={e => setProfileView(e.target.value as View)}><option value="overview">{t("Profile overview", "Расширенный профиль")}</option><option value="basic">{t("Basic profile", "Базовый профиль")}</option></select></label>
          <label>{t("Read path", "Путь чтения")}<select value={mode} disabled={active || reading} onChange={e => setMode(e.target.value as 'direct' | 'cache')}><option value="direct">{t("Direct PostgreSQL", "Напрямую в PostgreSQL")}</option><option value="cache">{t("Via OraCache", "Через OraCache")}</option></select></label>
          <button disabled={active || reading || !run || !!error || !Number.isInteger(profileID) || profileID < 1 || profileID > 10000}><Search size={16} />{t("Read profile", "Прочитать профиль")}</button>
        </form>
        <p className="benchmark-note benchmark-profile-note">{t("Manual cache reads use their own namespace. Repeat a read to observe MISS → HIT. Inspection is disabled during comparison to keep database counts isolated.", "Ручные чтения используют отдельное пространство ключей. Повторите чтение для перехода MISS → HIT. Просмотр отключён во время сравнения для чистоты счётчиков БД.")}</p>
        {profileError && <Problem>{problemText(profileError, lang)}</Problem>}
        {profile && <div className="benchmark-profile-result"><div className="row"><Badge label={sourceName(profile.source,t)} tone={profile.source === "hit" ? "good" : "neutral"} /><strong>{viewName(profile.view, t)}</strong><strong>{t("SQL SELECTs:","SQL SELECT:")} {profile.selects}</strong></div><pre>{JSON.stringify(profile.value, null, 2)}</pre></div>}
      </Panel>
    </>}
  </div>;
}
