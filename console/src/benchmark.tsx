import { useEffect, useRef, useState } from 'react';
import { useSearchParams } from 'react-router';
import { ArrowRight, BarChart3, Database, Play, Search, Server, Network, Monitor } from 'lucide-react';
import { api, message, send } from './api';
import type { Config } from './api';
import { Badge, Empty, Heading, Panel, Problem, Table } from './ui';
import { problemText, useI18n } from './i18n';
import { PhasePlot, phaseLabel } from './benchmark-plot';
import { CacheTopologyBlock, ReplicationMonitor, type BenchmarkTopology, type ReplicationResult, type WriteAck } from './benchmark-topology';
import { ReplicationPath, type WriteObservation } from './benchmark-replication-trace';
import './benchmark.css';

type Mode = 'direct' | 'cold' | 'warm';
type View = 'basic' | 'overview';
export interface NetworkSettings { client_rtt_ms: number; cache_rtt_ms: number; db_rtt_ms: number; replication_rtt_ms?: Record<string,number> }
export type Scenario='read'|'replication';
export type RateMode='fixed'|'unlimited';
interface Settings { scenario?:Scenario; rate_mode?:RateMode; requests: number; concurrency: number; rps: number; seed: number; view: View; network?: NetworkSettings }
export const localNetwork: NetworkSettings = {client_rtt_ms:0,cache_rtt_ms:0,db_rtt_ms:0};
export const networkPresets = {
  local: localNetwork,
  regional: {client_rtt_ms:20,cache_rtt_ms:4,db_rtt_ms:40},
  remote_db: {client_rtt_ms:4,cache_rtt_ms:4,db_rtt_ms:60},
  cross_region: {client_rtt_ms:40,cache_rtt_ms:80,db_rtt_ms:120},
} as const;
type NetworkPreset = keyof typeof networkPresets;
const replicationPresets:Record<NetworkPreset,number>={local:0,regional:40,remote_db:0,cross_region:120};
export function selectedPreset(network: NetworkSettings): NetworkPreset | 'custom' {
  return (Object.keys(networkPresets) as NetworkPreset[]).find(key=>Object.entries(networkPresets[key]).every(([k,v])=>network[k as keyof NetworkSettings]===v)&&Object.values(network.replication_rtt_ms??{}).every(v=>v===replicationPresets[key])) ?? 'custom';
}
export const validNetwork = (network: NetworkSettings) => [network.client_rtt_ms,network.cache_rtt_ms,network.db_rtt_ms,...Object.values(network.replication_rtt_ms??{})].every(value=>Number.isInteger(value) && value>=0 && value<=200);

type Translate = (en: string, ru: string) => string;
const english: Translate = (en) => en;
const viewName = (view: View | undefined, t: Translate) => view === 'overview' ? t('Profile overview', 'Расширенный профиль') : t('Basic profile', 'Базовый профиль');
const modeName = phaseLabel;
const sourceName = (source: string, t: Translate) => ({ direct:t('direct','напрямую'), miss:t('miss','промах MISS'), hit:t('hit','попадание HIT'), unknown:t('unknown','неизвестно') } as Record<string,string>)[source] ?? source;
export interface Result {
  mode: Mode; requests: number; success: number; errors: number;
  duration_ms: number; rps: number; p50_ms: number; p95_ms: number; p99_ms: number;
  db_selects: number; pg_selects: number; hits: number; misses: number; hit_rate: number;
}
export interface LiveMeasurement { mode: Mode; completed: number; success: number; errors: number; elapsed_ms: number; rps: number; p95_ms: number; hits?: number; misses?: number; db_selects?: number }
export interface PhaseWindow { readonly start_ms:number; readonly end_ms:number; readonly completed:number; readonly success:number; readonly errors:number; readonly rps:number; readonly p50_ms?:number; readonly p95_ms?:number; readonly p99_ms?:number; readonly hits:number; readonly misses:number; readonly response_selects:number }
export interface PhaseSeries { readonly mode:Mode; readonly interval_ms:number; readonly partial:boolean; readonly windows:readonly PhaseWindow[] }
export interface Run {
  readonly id?:string; readonly started_at?:string; readonly finished_at?:string; readonly series?:readonly PhaseSeries[];
  state: 'idle' | 'running' | 'done' | 'error'; phase: string; completed: number; total: number;
  settings: Settings; results: Result[] | null; error?: string; live?: LiveMeasurement;
  topology?:BenchmarkTopology; replication_results?:ReplicationResult[]; write_ack?:WriteAck; readonly write_observations?:readonly WriteObservation[];
}
const defaultSettings: Settings = { rate_mode:'fixed', requests: 1000, concurrency: 8, rps: 200, seed: 42, view: 'overview', network:localNetwork };
const controls = [
  { key: 'requests', title: 'Requests / phase', ru: 'Запросов за этап', min: 100, max: 5000 },
  { key: 'concurrency', title: 'Concurrent requests', ru: 'Параллельные запросы', min: 1, max: 32 },
  { key: 'rps', title: 'Target requests/s', ru: 'Целевых запросов/с', min: 20, max: 500 },
  { key: 'seed', title: 'Trace seed', ru: 'Seed последовательности', min: 1, max: 2147483647 },
] as const;
const phases = [
  { mode: 'direct', number: '01' },
  { mode: 'cold', number: '02' },
  { mode: 'warm', number: '03' },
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
// Keep exact measurements available without making eleven table rows the headline.
export function BenchmarkResults({results,run}:{results:Result[];run?:Run}) {
  const {t,locale}=useI18n();
  const fmt=format(locale);
  const rate=(r:Result)=>r.mode==='direct'?'—':`${fmt(r.hit_rate*100,1)}%`;
  return <section className="bench-record">
    {resultWarnings(results,t).map(warning=><Problem key={warning}>{warning}</Problem>)}
    <details className="bench-disclosure"><summary><span>{t('Measured results','Результаты измерений')}</span><small>{t('Exact values','Точные значения')} · {results.length} / 3</small></summary>
      {!results.length ? <Empty>{t('No completed phases yet.', 'Пока нет завершённых этапов.')}</Empty> : <div className="benchmark-result-body">
        <Table heads={[t('Metric','Метрика'), ...phases.map(p => p.number + ' · ' + modeName(p.mode, t))]}>
          {([
            [t('Successful / total', 'Успешные / всего'), (r: Result) => `${fmt(r.success)} / ${fmt(r.requests)}`],
            [t('HTTP p50 (ms)', 'HTTP p50 (мс)'), (r: Result) => r.success ? fmt(r.p50_ms, 2) : '—'],
            [t('HTTP p95 (ms)', 'HTTP p95 (мс)'), (r: Result) => r.success ? fmt(r.p95_ms, 2) : '—'],
            [t('HTTP p99 (ms)', 'HTTP p99 (мс)'), (r: Result) => r.success ? fmt(r.p99_ms, 2) : '—'],
            [t('Phase duration (ms)', 'Длительность этапа (мс)'), (r: Result) => fmt(r.duration_ms, 2)],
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
        {run && <div className="bench-export"><a className="button" download="oracache-benchmark.json" href={'data:application/json;charset=utf-8,'+encodeURIComponent(JSON.stringify(run,null,2))}>{t('Download run JSON','Скачать JSON прогона')}</a></div>}
      </div>}
    </details>
  </section>;
}
export const BenchmarkMonitor=PhasePlot;

// Counts describe the current measured phase only. Dots illustrate paths that
// had observed traffic, not individual network requests or ICMP measurements.
export function NetworkDiagram({network, change, disabled = false, run,topology,scenario='read'}: {network:NetworkSettings; change:(value:NetworkSettings)=>void; disabled?:boolean; run?:Run;topology?:BenchmarkTopology;scenario?:Scenario}) {
  const {t, locale} = useI18n();
  const fmt = format(locale);
  const [custom, setCustom] = useState(false);
  const [motion, setMotion] = useState(true);
  const live = run?.state === 'running' && scenario==='read' ? run.live : undefined;
  const applied = run?.state === 'running' ? run.settings.network ?? localNetwork : network;
  const preset = disabled && run?.state === 'running' ? selectedPreset(applied) : custom ? 'custom' : selectedPreset(network);
  const applyPreset=(key:NetworkPreset)=>({...networkPresets[key], ...(topology?.replication_targets?.length ? {replication_rtt_ms:Object.fromEntries(topology.replication_targets.map(id=>[id,replicationPresets[key]]))}: {})});
  const activeTraffic = (kind:keyof NetworkSettings) => kind==='client_rtt_ms' ? (live?.completed ?? 0) : kind==='cache_rtt_ms' ? (live?.mode === 'direct' ? 0 : (live?.hits ?? 0)+(live?.misses ?? 0)) : (live?.db_selects ?? 0);
  const link = (kind:'client_rtt_ms'|'cache_rtt_ms'|'db_rtt_ms', label:string, countLabel:string) => {
    const count=activeTraffic(kind);
    return <div className={`benchmark-net-link ${kind}`} key={kind}>
      <label>{label}<input type="number" min={0} max={200} required step={1} value={Number.isNaN(applied[kind]) ? '' : applied[kind]} disabled={disabled||scenario==='replication'}
        onChange={event=>{setCustom(true);change({...network,[kind]:event.target.valueAsNumber});}}/><span>{t('ms RTT','мс RTT')}</span></label>
      <div className={`benchmark-link-rail ${live && count>0?'traffic':''}`} data-link={kind} aria-hidden="true"><div className="benchmark-link-spine"/><ArrowRight size={17} aria-hidden="true"/>{live && count>0 && motion && <span className="benchmark-packet-track"><span className="benchmark-packet"/></span>}</div>
      <small>{live ? `${fmt(count)} ${countLabel}` : '—'}</small>
    </div>;
  };
  return <section className="benchmark-network">
    <div className="benchmark-network-head"><div><h3>{t('Network topology & RTT','Схема сети и RTT')}</h3><p>{t('Added round-trip delays, not measured ping.','Добавленные задержки, не измеренный ping.')}</p></div>
      <label>{t('Network scenario','Сетевой сценарий')}<select value={preset} disabled={disabled} onChange={e=>{const key=e.target.value as NetworkPreset|'custom';if(key==='custom'){setCustom(true);}else{setCustom(false);change(applyPreset(key));}}}>
        <option value="local">{t('Local · 0 / 0 / 0','Локальный · 0 / 0 / 0')}</option>
        <option value="regional">{t('Regional example · 20 / 4 / 40','Пример региона · 20 / 4 / 40')}{topology?.replication_targets?.length?' · repl 40':''}</option>
        <option value="remote_db">{t('Remote database · 4 / 4 / 60','Удалённая БД · 4 / 4 / 60')}</option>
        <option value="cross_region">{t('Cross-region example · 40 / 80 / 120','Межрегиональный пример · 40 / 80 / 120')}{topology?.replication_targets?.length?' · repl 120':''}</option>
        <option value="custom">{t('Custom','Вручную')}</option>
      </select></label><button type="button" disabled={disabled||preset==='local'} onClick={()=>{setCustom(false);change(applyPreset('local'));}}>{t('Reset to zero','Сбросить задержки')}</button>
    <div className="benchmark-net-motion"><button type="button" className="bare" aria-pressed={!motion} onClick={()=>setMotion(value=>!value)}>{motion ? t("Pause flow animation", "Приостановить анимацию") : t("Resume flow animation", "Возобновить анимацию")}</button></div></div><div className="benchmark-net-grid" data-disabled={scenario==='replication'}>
      <div className="benchmark-net-node net-client"><Monitor size={21}/><strong>{t('Client / load generator','Клиент / генератор')}</strong><small>HTTP</small></div>
      {link('client_rtt_ms',t('Client ↔ profiles','Клиент ↔ профили'),t('completed requests','выполненных запросов'))}
      <div className="benchmark-net-node net-profiles"><Server size={21}/><strong>{t('Profile service','Сервис профилей')}</strong><small>{t('Go · HTTP API','Go · HTTP API')}</small></div>
      {link('cache_rtt_ms',t('Profiles ↔ cache','Профили ↔ кэш'),t('cache read outcomes','исходов чтения из кэша'))}
      <CacheTopologyBlock topology={topology} delays={applied.replication_rtt_ms??{}} change={next=>{setCustom(true);change({...network,replication_rtt_ms:next});}} disabled={disabled} motion={motion} replicationResults={run?.state==='running'&&run.settings.scenario==='replication'?run.replication_results:[]}/>
      {link('db_rtt_ms',t('Profiles ↔ database','Профили ↔ БД'),t('observed SELECTs','наблюдаемых SELECT'))}
      <div className="benchmark-net-node net-db"><Database size={21}/><strong>PostgreSQL</strong><small>SQL</small></div>
    </div>
    {scenario==='replication'&&<ReplicationPath topology={topology} run={run} motion={motion}/>}
    {scenario==='replication'&&<p className="benchmark-network-foot">{t('Replication probe: direct gRPC to master and slave gateways. Profile service and PostgreSQL are not on this measured path.','Тест репликации: прямой gRPC в Gateway master и slave. Сервис профилей и PostgreSQL не участвуют в измерении.')}</p>}

    <p className="benchmark-network-foot"><Network size={15}/>{live ? t('Flow is illustrative, based on cumulative measured outcomes; dots are not individual packets.','Поток показан условно по накопленным наблюдаемым ответам; точки не являются отдельными пакетами.') : t('Configure the draft for the next run. Traffic is shown only during a measured phase.','Настройте следующий прогон. Поток показывается только на этапе измерения.')}</p>
  </section>;
}
export function AppliedNetwork({run}:{run:Run}) {
  const {t}=useI18n();
  const n=run.settings.network ?? localNetwork;
  return <div className="benchmark-applied"><strong>{t('Selected RTT for this run','Заданные RTT этого прогона')}:</strong> <span>{t('Client','Клиент')} {n.client_rtt_ms} {t('ms','мс')}</span><span>{t('Cache','Кэш')} {n.cache_rtt_ms} {t('ms','мс')}</span><span>{t('Database','БД')} {n.db_rtt_ms} {t('ms','мс')}</span>{Object.entries(n.replication_rtt_ms??{}).map(([region,delay])=><span key={region}>{t('Replication','Репликация')} → {region} {delay} {t('ms','мс')}</span>)}</div>;
}

export function BenchmarkPage({ config }: { config?: Config }) {
  const { t, lang } = useI18n();
  const [settings, setSettings] = useState<Settings>(defaultSettings);
  const [params, setParams] = useSearchParams();
  const choice = params.get('scenario');
  const requestedScenario: Scenario | undefined = choice === 'replication' ? 'replication' : choice === 'read' ? 'read' : undefined;
  const hydrated = useRef(false);
  const [runs, setRuns] = useState<Partial<Record<Scenario,Run>>>({});
  const [writes,setWrites]=useState(10);
  const [topology,setTopology]=useState<BenchmarkTopology>();
  const [topologyError,setTopologyError]=useState('');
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
  const measuredScenario: Scenario = run?.settings.scenario === 'replication' ? 'replication' : 'read';
  const scenario: Scenario = run?.state === 'running' ? measuredScenario : requestedScenario ?? measuredScenario;
  const setScenario = (value: Scenario) => setParams(previous => {
    const next = new URLSearchParams(previous); next.set('scenario',value); return next;
  });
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
        if (!disposed && epoch === requestEpoch.current) {
          setRun(data); setError('');
          if (data.state !== 'idle') {
            const measuredScenario: Scenario = data.settings.scenario === 'replication' ? 'replication' : 'read';
            setRuns(previous=>({...previous,[measuredScenario]:data}));
            if (!hydrated.current) {
              if (measuredScenario==='read') setSettings({...defaultSettings,...data.settings});
              else {
                setWrites(data.settings.requests);
                setSettings(previous=>({...previous,network:{...localNetwork,replication_rtt_ms:data.settings.network?.replication_rtt_ms??{}}}));
              }
            }
          }
          hydrated.current = true;
        }
      } catch (e) {
        if (!disposed && epoch === requestEpoch.current) setError(message(e));
      } finally {
        if (!disposed) timer = setTimeout(() => { void poll(); }, 750);
      }
    }
    void poll();
    return () => { disposed = true; controller.abort(); clearTimeout(timer); };
  }, [enabled]);
  useEffect(()=>{
    if(!enabled||active)return;
    const controller=new AbortController();
    let disposed=false,timer:ReturnType<typeof setTimeout>;
    async function discover(){
      try{
        const data=await api<BenchmarkTopology>('/benchmark/topology',{signal:controller.signal});
        if(!disposed){setTopology(data);setTopologyError('');}
      }catch(e){if(!disposed)setTopologyError(message(e));}
      finally{if(!disposed)timer=setTimeout(()=>{void discover();},3000);}
    }
    void discover();
    return ()=>{disposed=true;controller.abort();clearTimeout(timer);};
  },[enabled,active]);
  async function start() {
    requestEpoch.current++;
    setStarting(true); setStartError('');
    try {
      const requestedNetwork=settings.network??localNetwork;
      const data = await send<Run>('/benchmark/runs', scenario==='replication'?
        {...settings,scenario,requests:writes,concurrency:1,rate_mode:'unlimited',rps:0,network:{...localNetwork,replication_rtt_ms:requestedNetwork.replication_rtt_ms}}:
        {...settings,scenario,rps:settings.rate_mode==='unlimited'?0:settings.rps});

      requestEpoch.current++;
      setRun(data);
      hydrated.current = true;
      setRuns(previous=>({...previous,[scenario]:data}));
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
  const unlimited = settings.rate_mode==='unlimited';
  const canReplicate=!!topology?.ready && topology.regions.length>=2;
  const valid = (scenario==='replication'?canReplicate && Number.isInteger(writes)&&writes>=1&&writes<=100:
    controls.every(c => (c.key==='rps' && unlimited) || Number.isInteger(settings[c.key]) && settings[c.key] >= c.min && settings[c.key] <= c.max)) && validNetwork(settings.network ?? localNetwork);
  const available=!topology||topology.ready||(!topology.regions.length&&topology.error?.includes('not configured'));
  const currentTopology=run?.state==='running'?(run.topology??topology):topology;
  const observedRun = starting ? undefined : run?.state==='running' ? run : runs[scenario];
  const draft: Run = {state:'idle',phase:'idle',completed:0,total:0,results:[],settings:{...settings,scenario}};
  const diagram=<NetworkDiagram network={settings.network??localNetwork} run={observedRun} topology={currentTopology} scenario={scenario} change={network=>setSettings(s=>({...s,network}))} disabled={active}/>;
  return <div className="stack benchmark-page">
    <Heading title={t("Cache Benchmark", "Тестирование кэша")} caption={t('PostgreSQL and OraCache on the same HTTP workload','PostgreSQL и OraCache под одинаковой HTTP-нагрузкой')} icon={<BarChart3 size={24} />} />
    {!enabled ? <Panel title={t("Profile demo environment", "Демонстрационный стенд профилей")}><Empty>{config ? t('Benchmark services are not configured. Launch the profile demo stack to enable this page.', 'Сервисы тестирования не настроены. Запустите демонстрационный стенд профилей.') : t('Waiting for console configuration…', 'Ожидание конфигурации консоли…')}</Empty></Panel> : <>
      <div className="bench-launch">
        <div className="bench-experiment" role="group" aria-label={t('Experiment','Эксперимент')}>
          <button type="button" aria-pressed={scenario==='read'} disabled={active} onClick={()=>setScenario('read')}>{t('Profile reads','Чтения профилей')}</button>
          <button type="button" aria-pressed={scenario==='replication'} disabled={active||!canReplicate} onClick={()=>setScenario('replication')} title={!canReplicate?t('Requires at least two ready regions','Нужны минимум два готовых региона'):undefined}>{t('Write & replicate','Записи и репликация')}</button>
          {!canReplicate&&<small>{t('Replication requires 2+ ready regions','Репликация: нужны 2+ готовых региона')}</small>}
        </div>
        <form className={scenario==='read'?'benchmark-form':'benchmark-form replication-form'} onSubmit={e => { e.preventDefault(); void start(); }}>
          {scenario==='read'?<>
          <label className="benchmark-view-control">{t("Workload", "Сценарий нагрузки")}<select value={settings.view} disabled={active} onChange={e => setSettings(s => ({ ...s, view: e.target.value as View }))}><option value="overview">{t("Profile overview", "Расширенный профиль")}</option><option value="basic">{t("Basic profile", "Базовый профиль")}</option></select></label>
          {controls.filter(c=>c.key!=='rps').map(c => <label key={c.key}>{t(c.title,c.ru)}<input type="number" name={c.key} required min={c.min} max={c.max} step={1} value={Number.isNaN(settings[c.key])?'':settings[c.key]} disabled={active}
            onChange={e=>setSettings(s=>({...s,[c.key]:e.target.valueAsNumber}))} aria-describedby={c.key==='concurrency'?'bench-concurrency-help':undefined}/></label>)}
          <label>{t('Rate mode','Режим нагрузки')}<select name="rate_mode" value={settings.rate_mode??'fixed'} disabled={active} onChange={e=>setSettings(s=>({...s,rate_mode:e.target.value as RateMode,rps:e.target.value==='fixed'&&s.rps===0?defaultSettings.rps:s.rps}))}><option value="fixed">{t('Fixed RPS','Фиксированный RPS')}</option><option value="unlimited">{t('Unlimited RPS','Без лимита RPS')}</option></select></label>
          <label>{t('Target requests/s','Целевых запросов/с')}<input type="number" name="rps" required={!unlimited} min={20} max={500} step={1} value={unlimited||Number.isNaN(settings.rps)?'':settings.rps} placeholder={unlimited?t('No limit','Без лимита'):undefined} disabled={active||unlimited}
            onChange={e=>setSettings(s=>({...s,rps:e.target.valueAsNumber}))}/></label>
          </>:<label>{t('Sequential writes','Последовательных записей')}<input type="number" min={1} max={100} step={1} required value={Number.isNaN(writes)?'':writes} disabled={active} onChange={event=>setWrites(event.target.valueAsNumber)}/></label>}
          <button type="submit" className="primary" disabled={!valid || !available || active || reading || !run || !!error}><Play size={16} />{active ? t('Running…', 'Выполняется…') : scenario==='replication'?t('Measure replication','Проверить репликацию'):t('Compare modes', 'Сравнить режимы')}</button>
        </form>
        <small id="bench-concurrency-help" className="bench-concurrency-help">{scenario==='replication'?t('One write at a time; each slave is probed locally for the confirmed value. No profile/DB traffic.','Записи последовательно; каждый slave проверяется локальным чтением подтверждённого значения. Без запросов в профили и БД.'):unlimited?t('Each free slot starts another request immediately, up to 32 simultaneous requests.','Каждый свободный слот сразу отправляет следующий запрос. Не более 32 запросов одновременно.'):t('Concurrent requests = maximum in flight; total dispatch is capped at the target RPS.','Параллельные запросы — максимум одновременно. Общая частота отправки — не выше заданного RPS.')}</small>
        {topologyError&&<Problem>{problemText(topologyError,lang)}</Problem>}
        {error && <Problem>{problemText(error, lang)}</Problem>}
        {startError && <Problem>{problemText(startError, lang)}</Problem>}
        {observedRun?.error && <Problem>{problemText(observedRun.error, lang)}</Problem>}
      </div>
      {scenario==='replication'?<ReplicationMonitor run={observedRun} starting={starting} network={diagram}/>:<>
        <BenchmarkMonitor run={observedRun??draft} starting={starting} network={diagram}/>
        <BenchmarkResults results={observedRun?.results??[]} run={observedRun}/>
      </>}
      <details className="bench-disclosure"><summary><span>{t('Run methodology','Методика прогона')}</span></summary>
      <div className="bench-method">
        <p>{t('Added RTT is split across both directions by a network proxy. The values are configured, not measured ping.','Добавленная задержка RTT разделяется сетевым прокси между направлениями. Это заданные значения, а не измеренный ping.')}</p>
        <p>{t('The generator replays the same profile IDs, seed and HTTP endpoint: first PostgreSQL, then an empty cache namespace, then the same warmed keys.','Генератор повторяет те же ID, seed и HTTP-метод: сначала PostgreSQL, затем пустой кэш, затем те же прогретые ключи.')}</p>
        <p className="benchmark-note">{t("Basic profile: one indexed lookup. Profile overview: profile plus related indexed social connections and activity data. Both use real SQL without artificial delays.", "Базовый профиль: один индексный поиск. Расширенный: профиль, связи и активность по индексам. Оба используют реальные SQL-запросы без искусственной задержки.")}</p>
        {observedRun?.topology&&<p>{t('Measured topology','Топология замера')}: {observedRun.topology.regions.length} {t('regions','регионов')} · {observedRun.topology.partition_count} {t('shards per region','шардов на регион')} · rev {observedRun.topology.revision}</p>}
        {observedRun && <><p>{observedRun.settings.scenario==='replication'?t('Sequential write replication probe','Проверка репликации последовательных записей'):viewName(observedRun.settings.view,t)} · {observedRun.settings.requests} {observedRun.settings.scenario==='replication'?t('writes','записей'):t('requests per phase','запросов за этап')} · {observedRun.settings.concurrency} {t('concurrent requests','параллельных запросов')} · {observedRun.settings.rate_mode==='unlimited'?t('Unlimited RPS','Без ограничения RPS'):`${t('target','цель')} ${observedRun.settings.rps} RPS`} · seed {observedRun.settings.seed}</p><AppliedNetwork run={observedRun}/></>}
        <p>{t('Progress includes database preparation. The comparison chart shows cumulative phase aggregates; the timeline uses real completion windows recorded by the generator. Only successful full HTTP responses enter latency percentiles.','Общий прогресс включает подготовку БД. Сравнение показывает накопленные показатели этапов; динамика строится по реальным интервалам завершения запросов, записанным генератором. В перцентили входят только полные успешные HTTP-ответы.')}</p>
      </div></details>
      <details className="bench-disclosure"><summary><span>{t('Inspect a profile','Просмотр профиля')}</span><small>{t('Manual HTTP request','Ручной HTTP-запрос')}</small></summary>
        <form className="benchmark-profile" onSubmit={e => { e.preventDefault(); void inspect(); }}>
          <label>{t("Profile ID", "ID профиля")}<input type="number" min={1} max={10000} required value={Number.isNaN(profileID) ? '' : profileID} disabled={active || reading} onChange={e => setProfileID(e.target.valueAsNumber)} /></label>
          <label>{t("Profile view", "Вид профиля")}<select value={profileView} disabled={active || reading} onChange={e => setProfileView(e.target.value as View)}><option value="overview">{t("Profile overview", "Расширенный профиль")}</option><option value="basic">{t("Basic profile", "Базовый профиль")}</option></select></label>
          <label>{t("Read path", "Путь чтения")}<select value={mode} disabled={active || reading} onChange={e => setMode(e.target.value as 'direct' | 'cache')}><option value="direct">{t("Direct PostgreSQL", "Напрямую в PostgreSQL")}</option><option value="cache">{t("Via OraCache", "Через OraCache")}</option></select></label>
          <button disabled={active || reading || !run || !!error || !Number.isInteger(profileID) || profileID < 1 || profileID > 10000}><Search size={16} />{t("Read profile", "Прочитать профиль")}</button>
        </form>
        <p className="benchmark-note benchmark-profile-note">{t("Manual cache reads use their own namespace. Repeat a read to observe MISS → HIT. Inspection is disabled during comparison to keep database counts isolated.", "Ручные чтения используют отдельное пространство ключей. Повторите чтение для перехода MISS → HIT. Просмотр отключён во время сравнения для чистоты счётчиков БД.")}</p>
        {profileError && <Problem>{problemText(profileError, lang)}</Problem>}
        {profile && <div className="benchmark-profile-result"><div className="row"><Badge label={sourceName(profile.source,t)} tone={profile.source === "hit" ? "good" : "neutral"} /><strong>{viewName(profile.view, t)}</strong><strong>{t("SQL SELECTs:","SQL SELECT:")} {profile.selects}</strong></div><pre>{JSON.stringify(profile.value, null, 2)}</pre></div>}
      </details>
    </>}
  </div>;
}
