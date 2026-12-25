import type {WarmPreparation} from './benchmark-warm-preparation';
import {useManagedStandGate,type DatabaseMetrics} from './benchmark-stand';
import {PulseDashboard,type PulseWindow,type PulseResult} from './benchmark-pulse';
import type {NetworkCheck} from './benchmark-network-evidence';
import {NetworkObservations} from './benchmark-network-observations';
import {workloadKey} from './benchmark-provenance';
import {currentDemoPreset,demoPresetSettings,type DemoPreset} from './benchmark-demo-presets';
import { TopologyObservation } from './benchmark-topology-observation';
import { ProfileFreshness } from './benchmark-freshness';
import { experimentScenario, recordedTopologyKey, safeRevision } from './benchmark-repeatability';
import type { LatencyDistribution } from './benchmark-latency';
import { useEffect, useRef, useState } from 'react';
import { Link, useSearchParams } from 'react-router';
import { ArrowRight, BarChart3, Database, Play, Search, Server, Network, Monitor, Square, Gauge, LayoutDashboard, Pause, Users, MapPin, Activity, History, RotateCcw } from 'lucide-react';
import { api, message, send } from './api';
import type { Config } from './api';
import { Badge, Empty, Heading, Panel, Problem } from './ui';
import { problemText, useI18n } from './i18n';
import { isManualProfileKey, manualKeyLink } from './demo-key';
import { PhasePlot } from './benchmark-plot';
import { BenchmarkResults } from './benchmark-results';
export { BenchmarkResults, resultWarnings } from './benchmark-results';
import { RunJournal } from './benchmark-history';
import { ReportButton } from './benchmark-report';
import { patterns, patternName, patternRule, WorkloadPlanSummary, type AccessPattern, type WorkloadPlan } from './benchmark-workload';
import type { PGWork } from './benchmark-pgwork';
import { CacheTopologyBlock, ReplicationMonitor, type BenchmarkTopology, type ReplicationResult, type WriteAck } from './benchmark-topology';
import { ReplicationPath, type WriteObservation, type ReplicationPlan } from './benchmark-replication-trace';
import './benchmark.css';
import { StressControls, StressPath, StressResults } from './benchmark-stress';
import { CockpitInstrument } from './benchmark-cockpit';
import { FlowLatencyPanel } from './benchmark-flow-summary';
import { Settings2 } from 'lucide-react';
import './benchmark-cockpit-layout.css';
import './benchmark-demo-controls.css';
import { defaultStressSettings, stressIssue, type StressSettings, type StressResult } from './benchmark-stress-types';
import {profileControls as controls,profileConcurrencyBounds,profileIssue,replicationIssue,issue,httpLimits,replicationBounds,rttBounds,validRTT,validNetwork as networkValid} from './benchmark-validation';
import {durationBounds,durationPresets,durationDraft,isTimed,isMaximum,maximumDraft,fixedDurationDraft,expectedOffers,profileRequest} from './benchmark-duration';

type Mode = 'direct' | 'cold' | 'warm';
type View = 'basic' | 'overview';
export interface NetworkSettings { client_rtt_ms: number; cache_rtt_ms: number; db_rtt_ms: number; replication_rtt_ms?: Record<string,number> }
export type Scenario='read'|'replication'|'stress';
export type RateMode='fixed'|'unlimited';
interface Settings { profile_count?:number; pulse?:{write_rps:number;auto_concurrency:boolean;duration_sec?:number;saturate_read?:boolean;saturate_write?:boolean}; scenario?:Scenario; rate_mode?:RateMode; requests: number; concurrency: number; rps: number; seed: number; view: View; access_pattern?:AccessPattern; network?: NetworkSettings; stress?:StressSettings }
export const localNetwork: NetworkSettings = {client_rtt_ms:0,cache_rtt_ms:0,db_rtt_ms:0};
export const networkPresets = {
  local: localNetwork,
  regional: {client_rtt_ms:20,cache_rtt_ms:4,db_rtt_ms:40},
  remote_db: {client_rtt_ms:4,cache_rtt_ms:4,db_rtt_ms:60},
  db_only: {client_rtt_ms:0,cache_rtt_ms:0,db_rtt_ms:60},
  cross_region: {client_rtt_ms:40,cache_rtt_ms:80,db_rtt_ms:120},
} as const;
type NetworkPreset = keyof typeof networkPresets;
const replicationPresets:Record<NetworkPreset,number>={local:0,regional:40,remote_db:0,db_only:0,cross_region:120};
export function selectedPreset(network: NetworkSettings): NetworkPreset | 'custom' {
  return (Object.keys(networkPresets) as NetworkPreset[]).find(key=>Object.entries(networkPresets[key]).every(([k,v])=>network[k as keyof NetworkSettings]===v)&&Object.values(network.replication_rtt_ms??{}).every(v=>v===replicationPresets[key])) ?? 'custom';
}
export const validNetwork=(network:NetworkSettings)=>networkValid(network);
export const validReplicationNetwork=(network:NetworkSettings)=>networkValid(network,true);
export function selectedReplicationPreset(network:NetworkSettings,targets:readonly string[]):'local'|'regional'|'cross_region'|'custom' {
  const values=targets.map(id=>network.replication_rtt_ms?.[id]??0);
  if(values.every(v=>v===0))return 'local';
  if(values.every(v=>v===40))return 'regional';
  if(values.every(v=>v===120))return 'cross_region';
  return 'custom';
}

type Translate = (en: string, ru: string) => string;
const viewName = (view: View | undefined, t: Translate) => view === 'overview' ? t('Profile overview', 'Расширенный профиль') : t('Basic profile', 'Базовый профиль');
const sourceName = (source: string, t: Translate) => ({ direct:t('direct','напрямую'), miss:t('miss','промах MISS'), hit:t('hit','попадание HIT'), unknown:t('unknown','неизвестно') } as Record<string,string>)[source] ?? source;
export interface Result { pulse?:PulseResult;
  mode: Mode; requests: number; success: number; errors: number;
  duration_ms: number; rps: number; p50_ms: number; p95_ms: number; p99_ms: number;
  db_selects: number; pg_selects: number; hits: number; misses: number; hit_rate: number; pg_work?:PGWork; pg_work_issue?:string; latency_distribution?:LatencyDistribution;
}
export interface LiveMeasurement { pulse?:PulseResult; mode: Mode; completed: number; success: number; errors: number; elapsed_ms: number; rps: number; p95_ms: number; hits?: number; misses?: number; db_selects?: number }
export interface PhaseWindow { readonly pulse?:PulseWindow; readonly start_ms:number; readonly end_ms:number; readonly completed:number; readonly success:number; readonly errors:number; readonly rps:number; readonly p50_ms?:number; readonly p95_ms?:number; readonly p99_ms?:number; readonly hits:number; readonly misses:number; readonly response_selects:number }
export interface PhaseSeries { readonly mode:Mode; readonly interval_ms:number; readonly partial:boolean; readonly windows:readonly PhaseWindow[] }
export interface DeploymentReceipt {readonly receipt_id:string;readonly source_revision:string;readonly source_dirty:boolean;readonly requested:{readonly regions:number;readonly partitions:number;readonly replicas:number;readonly gateways:number;readonly profile_count:number;readonly shared_buffers_mb:number}}
export interface Run {
  readonly deployment?:DeploymentReceipt;
  readonly database?: DatabaseMetrics;
  readonly warm_preparation?:WarmPreparation;
  readonly id?:string; readonly started_at?:string; readonly finished_at?:string; readonly series?:readonly PhaseSeries[];
  readonly cancel_requested?:boolean; readonly network_checks?:readonly NetworkCheck[];
  state: 'idle' | 'running' | 'done' | 'error' | 'cancelled'; phase: string; completed: number; total: number;
  settings: Settings; results: Result[] | null; error?: string; live?: LiveMeasurement;
  stress?:StressResult;
  topology?:BenchmarkTopology; readonly topology_start_at?:string; readonly topology_end?:BenchmarkTopology; readonly topology_end_at?:string; readonly topology_status?:'start_only'|'matched'|'changed'|'unavailable'; readonly workload_plan?:WorkloadPlan; readonly replication_plan?:ReplicationPlan; replication_results?:ReplicationResult[]; write_ack?:WriteAck; readonly write_observations?:readonly WriteObservation[];
}
// A fresh stand opens with an actual named preset, not a misleading 'Custom' draft.
const defaultSettings: Settings = demoPresetSettings('local_overview', []);
const format = (locale: string) => (n: number, precision = 0) => n.toLocaleString(locale, { maximumFractionDigits: precision, minimumFractionDigits: precision });
export const BenchmarkMonitor=PhasePlot;

// Counts describe the current measured phase only. Dots illustrate paths that
// had observed traffic, not individual network requests or ICMP measurements.
export function NetworkDiagram({network, change, disabled = false, run,topology,scenario='read'}: {network:NetworkSettings; change:(value:NetworkSettings)=>void; disabled?:boolean; run?:Run;topology?:BenchmarkTopology;scenario?:Scenario}) {
  const {t, locale} = useI18n();
  const fmt = format(locale);
  const [custom, setCustom] = useState<NetworkSettings>();
  const [replicationCustom,setReplicationCustom]=useState<NetworkSettings>();
  const [motion, setMotion] = useState(true);
  const live = run?.state === 'running' && scenario==='read' ? run.live : undefined;
  const applied = run?.state === 'running' ? run.settings.network ?? localNetwork : network;
  const replicaMode=scenario==='replication';
  const targets=topology?.replication_targets??[];
  const frozen=disabled&&run?.state==='running';
  const preset=replicaMode?(replicationCustom===network&&!frozen?'custom':selectedReplicationPreset(applied,targets)):(custom===network&&!frozen?'custom':selectedPreset(applied));
  const applyPreset=(key:NetworkPreset)=>replicaMode?{...network,replication_rtt_ms:Object.fromEntries(targets.map(id=>[id,replicationPresets[key]]))}:{...networkPresets[key], ...(targets.length ? {replication_rtt_ms:Object.fromEntries(targets.map(id=>[id,replicationPresets[key]]))}: {})};
  const choosePreset=(key:NetworkPreset|'custom')=>{if(replicaMode)setReplicationCustom(key==='custom'?network:undefined);else setCustom(key==='custom'?network:undefined);if(key!=='custom')change(applyPreset(key));};
  const activeTraffic = (kind:keyof NetworkSettings) => kind==='client_rtt_ms' ? (live?.completed ?? 0) : kind==='cache_rtt_ms' ? (live?.mode === 'direct' ? 0 : (live?.hits ?? 0)+(live?.misses ?? 0)) : (live?.db_selects ?? 0);
  const link = (kind:'client_rtt_ms'|'cache_rtt_ms'|'db_rtt_ms', label:string, countLabel:string) => {
    const count=activeTraffic(kind);
    return <div className={`benchmark-net-link ${kind}`} key={kind}>
      <label>{label}<input type="number" min={rttBounds.min} max={rttBounds.max} aria-invalid={!validRTT(applied[kind])||undefined} required step={1} value={Number.isNaN(applied[kind]) ? '' : applied[kind]} disabled={disabled}
        onChange={event=>{const updated={...network,[kind]:event.target.valueAsNumber};setCustom(updated);change(updated);}}/><span>{t('ms RTT','мс RTT')}</span></label>
      <div className={`benchmark-link-rail ${live && count>0?'traffic':''}`} data-link={kind} aria-hidden="true"><div className="benchmark-link-spine"/><ArrowRight size={17} aria-hidden="true"/>{live && count>0 && motion && <span className="benchmark-packet-track"><span className="benchmark-packet"/></span>}</div>
      <small>{live ? `${fmt(count)} ${countLabel}` : '—'}</small>
    </div>;
  };
  const cache=<CacheTopologyBlock topology={topology} frozen={run?.state==='running'&&!!run.topology} delays={applied.replication_rtt_ms??{}} change={next=>{const updated={...network,replication_rtt_ms:next};if(replicaMode)setReplicationCustom(selectedReplicationPreset(updated,targets)==='custom'?updated:undefined);else setCustom(selectedPreset(updated)==='custom'?updated:undefined);change(updated);}} disabled={disabled} motion={motion} replicationResults={run?.state==='running'&&run.settings.scenario==='replication'?run.replication_results:[]}/>;
  return <section className="benchmark-network" data-scenario={scenario}>
    <div className="benchmark-network-head"><div><h3>{t('Network topology & RTT','Схема сети и RTT')}</h3><p>{t('Added round-trip delays, not measured ping.','Добавленные задержки, не измеренный ping.')}</p></div>
      <label>{replicaMode?t('Replication network scenario','Сетевой сценарий репликации'):t('Network scenario','Сетевой сценарий')}<select aria-label={replicaMode?t('Replication network scenario','Сетевой сценарий репликации'):t('Network scenario','Сетевой сценарий')} value={preset} disabled={disabled||(replicaMode&&!targets.length)} onChange={e=>choosePreset(e.target.value as NetworkPreset|'custom')}>
        <option value="local">{replicaMode?t('Local · 0 ms','Локальный · 0 мс'):t('Local · 0 / 0 / 0','Локальный · 0 / 0 / 0')}</option>
        <option value="regional">{replicaMode?t('Regional · 40 ms per slave','Региональный · 40 мс на slave'):t('Regional example · 20 / 4 / 40','Пример региона · 20 / 4 / 40')+(targets.length?' · repl 40':'')}</option>
        {!replicaMode&&<option value="remote_db">{t('Remote database · 4 / 4 / 60','Удалённая БД · 4 / 4 / 60')}</option>}
        {!replicaMode&&<option value="db_only">{t('Database-only WAN · 0 / 0 / 60','Только задержка БД · 0 / 0 / 60')}</option>}
        <option value="cross_region">{replicaMode?t('Cross-region · 120 ms per slave','Межрегиональный · 120 мс на slave'):t('Cross-region example · 40 / 80 / 120','Межрегиональный пример · 40 / 80 / 120')+(targets.length?' · repl 120':'')}</option>
        <option value="custom">{t('Custom','Вручную')}</option>
      </select></label><button type="button" disabled={disabled||preset==='local'||(replicaMode&&!targets.length)} onClick={()=>choosePreset('local')}>{replicaMode?t('Reset replication RTT','Сбросить RTT репликации'):t('Reset to zero','Сбросить задержки')}</button>
    <div className="benchmark-net-motion"><button type="button" className="bare" aria-label={motion?t('Pause flow animation','Приостановить анимацию'):t('Resume flow animation','Возобновить анимацию')} title={motion?t('Pause flow animation','Приостановить анимацию'):t('Resume flow animation','Возобновить анимацию')} onClick={()=>setMotion(value=>!value)}>{motion?<Pause size={15} aria-hidden="true"/>:<Play size={15} aria-hidden="true"/>}</button></div></div>
    <div className="bench-control-lane">
      <div className="bench-control-caption"><b>{t('Run control','Управление прогоном')}</b><small>{t('Not timed','Не измеряется')}</small></div>
      <ol aria-label={t('Run control path','Путь управления прогоном')}>
        <li><Monitor size={15} aria-hidden="true"/>{t('Browser','Браузер')}</li>
        <li><ArrowRight size={13} aria-hidden="true"/><LayoutDashboard size={15} aria-hidden="true"/>Console API</li>
        <li><ArrowRight size={13} aria-hidden="true"/><Gauge size={15} aria-hidden="true"/>Go loadgen</li>
      </ol>
    </div>
    <div className="bench-path-caption"><span>{replicaMode?t('Direct gRPC experiment','Прямой эксперимент gRPC'):t('Measured HTTP path','Измеряемый путь HTTP')}</span><small data-frozen={frozen}>{frozen?t('Frozen for run','Зафиксировано'):disabled?t('Settings locked','Настройки заблокированы'):t('Next run settings','Настройки следующего прогона')}</small></div>
    {replicaMode?<>
      <ReplicationPath topology={topology} run={run} motion={motion} cache={cache}/>
      <div className="repl-inactive-http"><b>{t('HTTP path · inactive','Путь HTTP · не активен')}</b><span>{t('Profile service and PostgreSQL are not on the measured path.','Сервис профилей и PostgreSQL не участвуют в измерении.')}</span><div><span>{t('Client ↔ profiles','Клиент ↔ профили')} <b>{Number.isFinite(applied.client_rtt_ms)?fmt(applied.client_rtt_ms):'—'} {t('ms','мс')}</b></span><span>{t('Profiles ↔ cache','Профили ↔ кэш')} <b>{Number.isFinite(applied.cache_rtt_ms)?fmt(applied.cache_rtt_ms):'—'} {t('ms','мс')}</b></span><span>{t('Profiles ↔ database','Профили ↔ БД')} <b>{Number.isFinite(applied.db_rtt_ms)?fmt(applied.db_rtt_ms):'—'} {t('ms','мс')}</b></span></div></div>
    </>:<div className="benchmark-net-grid">
      <div className="benchmark-net-node net-client"><Gauge size={21}/><strong>{t('Load generator','Нагрузчик')}</strong><small>Go · HTTP</small></div>
      {link('client_rtt_ms',t('Client ↔ profiles','Клиент ↔ профили'),t('completed requests','выполненных запросов'))}
      <div className="benchmark-net-node net-profiles"><Server size={21}/><strong>{t('Profile service','Сервис профилей')}</strong><small>{t('Go · HTTP API','Go · HTTP API')}</small></div>
      {link('cache_rtt_ms',t('Profiles ↔ cache','Профили ↔ кэш'),t('cache read outcomes','исходов чтения из кэша'))}
      {cache}
      {link('db_rtt_ms',t('Profiles ↔ database','Профили ↔ БД'),t('observed SELECTs','наблюдаемых SELECT'))}
      <div className="benchmark-net-node net-db"><Database size={21}/><strong>PostgreSQL</strong><small>SQL</small></div>
    </div>}

    {!replicaMode&&<p className="benchmark-network-foot"><Network size={15}/>{live ? t('Flow is illustrative, based on cumulative measured outcomes; dots are not individual packets.','Поток показан условно по накопленным наблюдаемым ответам; точки не являются отдельными пакетами.') : t('Configure the draft for the next run. Traffic is shown only during a measured phase.','Настройте следующий прогон. Поток показывается только на этапе измерения.')}</p>}
  </section>;
}
function DemoProfileSummary({value,bodyBytes}:{value:unknown;bodyBytes:number}) {
  const {t,locale}=useI18n();
  if(!value||typeof value!=='object'||Array.isArray(value))return null;
  const data=value as Record<string,unknown>;
  const name=typeof data.full_name==='string'?data.full_name:undefined;
  const city=typeof data.city==='string'?data.city:undefined;
  const age=typeof data.age==='number'&&Number.isFinite(data.age)?data.age:undefined;
  const connections=Array.isArray(data.connections)?data.connections.length:undefined;
  const activity=data.activity&&typeof data.activity==='object'&&!Array.isArray(data.activity)?Object.values(data.activity):undefined;
  const events=activity?.every(v=>typeof v==='number'&&Number.isSafeInteger(v)&&v>=0)?(activity as number[]).reduce((sum,n)=>sum+n,0):undefined;
  if(!name&&!city&&age===undefined&&connections===undefined&&events===undefined)return null;
  return <section className="demo-profile-summary" aria-label={t('Actual profile response summary','Краткое содержание ответа профиля')}>
    <div className="demo-profile-identity"><span aria-hidden="true">{name?.split(/\s+/).slice(0,2).map(s=>s[0]).join('').toUpperCase()||'P'}</span><div><b>{name??t('Demo profile','Тестовый профиль')}</b><small>{age!==undefined&&`${t('Age','Возраст')}: ${age.toLocaleString(locale)}`}{age!==undefined&&city?' · ':''}{city&&<><MapPin size={12} aria-hidden="true"/>{city}</>}</small></div></div>
    {connections!==undefined&&<div><Users size={19} aria-hidden="true"/><strong>{connections.toLocaleString(locale)}</strong><small>{t('connections','связей')}</small></div>}
    {events!==undefined&&<div><Activity size={19} aria-hidden="true"/><strong>{events.toLocaleString(locale)}</strong><small>{t('activity events','событий активности')}</small></div>}
    <div><Database size={19} aria-hidden="true"/><strong>{(bodyBytes/1024).toLocaleString(locale,{maximumFractionDigits:2})}</strong><small>{t('KiB JSON body','КиБ тела JSON')}</small></div>
  </section>;
}
export function AppliedNetwork({run}:{run:Run}) {
  const {t}=useI18n();
  const n=run.settings.network ?? localNetwork;
  return <div className="benchmark-applied"><strong>{t('Selected RTT for this run','Заданные RTT этого прогона')}:</strong> <span>{t('Client','Клиент')} {n.client_rtt_ms} {t('ms','мс')}</span><span>{t('Cache','Кэш')} {n.cache_rtt_ms} {t('ms','мс')}</span><span>{t('Database','БД')} {n.db_rtt_ms} {t('ms','мс')}</span>{Object.entries(n.replication_rtt_ms??{}).map(([region,delay])=><span key={region}>{t('Replication','Репликация')} → {region} {delay} {t('ms','мс')}</span>)}</div>;
}

export function BenchmarkPage({ config }: { config?: Config }) {
  const { t, lang, locale } = useI18n();
  const [settings, setSettings] = useState<Settings>(defaultSettings);
  const lastFixedTargets=useRef({read:defaultSettings.rps,write:defaultSettings.pulse?.write_rps??0});
  const networkDrawer=useRef<HTMLDetailsElement>(null);
  const detailDrawer=useRef<HTMLDetailsElement>(null);
  const [params, setParams] = useSearchParams();
  const choice = params.get('scenario');
  const requestedScenario: Scenario | undefined = choice === 'replication' || choice==='read' || choice==='stress' ? choice : undefined;
  const hydrated = useRef(false);
  const historyHydrated=useRef(false);
  const [prepared,setPrepared]=useState<{source:Run;removed:string[];added:string[]}>();
  const [runs, setRuns] = useState<Partial<Record<Scenario,Run>>>({});
  const [writes,setWrites]=useState(10);
  const [stressSettings,setStressSettings]=useState<StressSettings>(defaultStressSettings);
  const initializedStressRegions=useRef(false);
  const [topology,setTopology]=useState<BenchmarkTopology>();
  const [topologyError,setTopologyError]=useState('');
  const [run, setRun] = useState<Run>();
  const [error, setError] = useState('');
  const [startError, setStartError] = useState('');
  const [starting, setStarting] = useState(false);
  const [stopID,setStopID] = useState<string>();
  const requestEpoch = useRef(0);
  const [profileID, setProfileID] = useState(1);
  const [profileView, setProfileView] = useState<View>('overview');
  const [mode, setMode] = useState<'direct' | 'cache'>('cache');
  const [reading, setReading] = useState(false);
  const [freshnessBusy,setFreshnessBusy]=useState(false);
  const [profile, setProfile] = useState<{ value: unknown; source: string; selects: string; view: View; id:number; bodyBytes:number; cacheKey?:string; region?:string }>();
  const [profileError, setProfileError] = useState('');
  const active = starting || run?.state === 'running';
  const standGate=useManagedStandGate();
  const settingsLocked=active||!run||!!error||standGate.blocked;
  const measuredScenario: Scenario = run ? experimentScenario(run) : 'read';
  const scenario: Scenario = run?.state === 'running' ? measuredScenario : requestedScenario ?? 'read';
  const setScenario = (value: Scenario) => setParams(previous => {
    const next = new URLSearchParams(previous); next.set('scenario',value); return next;
  });
  const enabled = config?.benchmark_enabled === true;
  useEffect(() => {
    if (!enabled) return;
    let disposed = false;
    let timer: ReturnType<typeof setTimeout>;
    const controller = new AbortController();
    async function restoreRecent(epoch:number,current:Run) {
      // Only display immutable archived evidence. Do not copy its configuration
      // into the editable launch form unless the user chooses Reuse settings.
      try {
        const entries=await api<Run[]>('/benchmark/runs/history',{signal:controller.signal});
        const latest=(['read','replication','stress'] as const).flatMap(scenario=>{
          if(current.state!=='idle'&&experimentScenario(current)===scenario)return [];
          const entry=entries.find(r=>r.id&&experimentScenario(r)===scenario&&(r.state==='done'||r.state==='error'||r.state==='cancelled'));
          return entry?.id?[{scenario,id:entry.id}]:[];
        });
        const restored=await Promise.allSettled(latest.map(async ({scenario,id})=>({scenario,record:await api<Run>(`/benchmark/runs/${encodeURIComponent(id)}`,{signal:controller.signal})})));
        if(!disposed&&epoch===requestEpoch.current)setRuns(previous=>{
          const next={...previous};
          for(const result of restored)if(result.status==='fulfilled'&&!next[result.value.scenario])next[result.value.scenario]=result.value.record;
          return next;
        });
      } catch {
        // The journal itself reports storage/API issues; unrelated measurement
        // controls remain available if restoring historical evidence fails.
      }
    }
    async function poll() {
      const epoch = requestEpoch.current;
      try {
        const data = await api<Run>('/benchmark/runs/current', { signal: controller.signal });
        if (!disposed && epoch === requestEpoch.current) {
          setRun(data); setError('');
          if (data.state !== 'idle') {
            const measuredScenario: Scenario = experimentScenario(data);
            setRuns(previous=>({...previous,[measuredScenario]:data}));
            if (!hydrated.current) {
              if (measuredScenario==='read') {const restored={...defaultSettings,...data.settings,pulse:data.settings.pulse};setSettings(data.state==='running'||isTimed(restored)?restored:durationDraft(restored));}
              else if(measuredScenario==='stress'&&data.settings.stress){setStressSettings(data.settings.stress);initializedStressRegions.current=true;}
              else if(measuredScenario==='replication') {
                setWrites(data.settings.requests);
                setSettings(previous=>({...previous,network:{...localNetwork,replication_rtt_ms:data.settings.network?.replication_rtt_ms??{}}}));
              }
            }
          }
          hydrated.current = true;
          if(!historyHydrated.current){historyHydrated.current=true;void restoreRecent(epoch,data);}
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
  useEffect(()=>{
    if(initializedStressRegions.current||!topology?.ready)return;
    const master=topology.regions.find(r=>r.role==='master')?.id;
    if(master){initializedStressRegions.current=true;setStressSettings(previous=>({...previous,read_regions:previous.read_rps>0||previous.saturate_read?[master]:[]}));}
  },[topology]);
  function prepareExperiment(id:DemoPreset) {
    if(settingsLocked||reading||freshnessBusy||!topology)return;
    setSettings(demoPresetSettings(id,topology.replication_targets??[]));
    setPrepared(undefined);
    setStartError('');
  }
  function reuseSettings(record:Run) {
    if(settingsLocked||reading||freshnessBusy||!topology)return;
    const saved=record.settings.network??localNetwork;
    const targets=topology.replication_targets??[];
    const recordedTargets=Object.keys(saved.replication_rtt_ms??{});
    const removed=recordedTargets.filter(id=>!targets.includes(id));
    const added=targets.filter(id=>!recordedTargets.includes(id));
    const replicaRTT=Object.fromEntries(targets.map(id=>[id,saved.replication_rtt_ms?.[id]??0]));
    if(experimentScenario(record)==='stress'&&record.settings.stress){
      setStressSettings(record.settings.stress);initializedStressRegions.current=true;
    }else if(experimentScenario(record)==='replication'){
      setWrites(record.settings.requests);
      setSettings(previous=>({...previous,network:{...localNetwork,...previous.network,replication_rtt_ms:replicaRTT}}));
    }else{
      setSettings({...defaultSettings,...record.settings,pulse:record.settings.pulse,network:{...localNetwork,...saved,replication_rtt_ms:replicaRTT}});
    }
    setPrepared({source:record,removed,added});
    setStartError('');
  }
  async function start() {
    if(active||reading||freshnessBusy||!run||error||!valid||!available)return;
    requestEpoch.current++;
    setStarting(true); setStartError('');
    try {
      const requestedNetwork=settings.network??localNetwork;
      const data = await send<Run>('/benchmark/runs', scenario==='stress'?{scenario:'stress',stress:stressSettings,network:localNetwork}:scenario==='replication'?
        {...settings,pulse:undefined,scenario,requests:writes,concurrency:1,rate_mode:'unlimited',rps:0,network:{...localNetwork,replication_rtt_ms:requestedNetwork.replication_rtt_ms}}:
        httpBenchmarkRequest);

      requestEpoch.current++;
      setRun(data);
      hydrated.current = true;
      setPrepared(undefined);
      setRuns(previous=>({...previous,[scenario]:data}));
    } catch (e) { setStartError(message(e)); }
    finally { setStarting(false); }
  }
  async function stop() {
    if (!run?.id || run.state!=='running' || run.cancel_requested || stopID===run.id) return;
    const id=run.id;
    setStopID(id); setStartError('');
    try {
      await send<{id:string;cancel_requested:boolean}>(`/benchmark/runs/${encodeURIComponent(id)}/cancel`,{});
    } catch (e) {
      setStopID(previous=>previous===id?undefined:previous);
      setStartError(message(e));
    }
  }
  async function inspect() {
    if(active||reading||freshnessBusy||standGate.blocked)return;
    setReading(true); setProfileError(''); setProfile(undefined);
    try {
      const res = await fetch(`/api/v1/benchmark/profiles/${profileID}?mode=${mode}&view=${profileView}`);
      if (!res.ok) {
        const detail = await res.json().catch(() => ({})) as { error?: string };
        throw new Error(detail.error ?? `HTTP ${res.status}`);
      }
      const source=res.headers.get('X-Profile-Source')??'unknown';
      const cacheKey=res.headers.get('X-Profile-Cache-Key');
      const raw=await res.text();
      setProfile({ value: JSON.parse(raw) as unknown, bodyBytes:new TextEncoder().encode(raw).length, source, selects: res.headers.get('X-DB-Queries') ?? '—', view: profileView, id:profileID, cacheKey:mode==='cache'&&(source==='hit'||source==='miss')&&isManualProfileKey(cacheKey)?cacheKey:undefined, region:topology?.regions.find(r=>r.role==='master')?.id });
    } catch (e) { setProfileError(message(e)); }
    finally { setReading(false); }
  }
  const stopping = run?.state==='running' && (run.cancel_requested || (!!run.id&&stopID===run.id));
  const unlimited = settings.rate_mode==='unlimited';
  const timed=isTimed(settings),maximum=isMaximum(settings);
  const duration=settings.pulse?.duration_sec;
  const canReplicate=!!topology?.ready && topology.regions.length>=2;
  const validation=scenario==='stress'?(topology?.ready?stressIssue(stressSettings,topology.regions.map(r=>r.id)):issue([],'Wait until the stand topology is ready.','Дождитесь готовности топологии стенда.')):scenario==='replication'?replicationIssue(writes,settings.network??localNetwork,!!topology?.ready,topology?.regions.length??0):profileIssue(settings,standGate.knownProfileCount);
  const valid=!validation;
  const invalid=(field:string)=>validation?.fields.includes(field)||undefined;
  const hintId='benchmark-launch-feedback';
  const httpBenchmarkRequest=profileRequest(settings);
  const available=!standGate.blocked&&(!topology||topology.ready||(!topology.regions.length&&topology.error?.includes('not configured')));
  const availabilityIssue=standGate.blocked?issue([],'The stand is busy or not ready. Wait or open stand settings.','Стенд занят или не готов. Дождитесь запуска или откройте настройки стенда.'):!available?issue([],'The topology is not ready. Check stand settings.','Топология не готова. Проверьте настройки стенда.'):!run&&!error?issue([],'Connecting to the test service…','Подключаемся к сервису тестирования…'):reading||freshnessBusy?issue([],'Finish the manual profile check first.','Сначала завершите ручную проверку профиля.'):undefined;
  const launchFeedback=!active&&!error?(availabilityIssue??validation):undefined;
  const currentTopology=run?.state==='running'?(run.topology??topology):topology;
  const observedRun = starting ? undefined : run?.state==='running' ? run : runs[scenario];
  const retained=observedRun?.id&&observedRun.state!=='running'&&observedRun.id!==run?.id;
  const sourceTopology=recordedTopologyKey(prepared?.source.topology);
  const draftTopology=recordedTopologyKey(topology);
  const sameDraftTopology=sourceTopology!==undefined&&draftTopology!==undefined&&sourceTopology===draftTopology;
  const draft: Run = {state:'idle',phase:'idle',completed:0,total:0,results:[],topology:currentTopology,settings:{...settings,scenario,...(scenario==='stress'?{stress:stressSettings}:scenario==='replication'?{requests:writes}: {})}};
  const recorded=observedRun?.id&&observedRun.state!=='running'?observedRun:undefined;
  const draftChanged=!!recorded&&workloadKey(recorded.settings,scenario)!==workloadKey(draft.settings,scenario);
  const oldSettings=recorded?.settings;
  const oldRate=scenario==='stress'&&oldSettings?.stress&&(oldSettings.stress.saturate_read||oldSettings.stress.saturate_write)?`GET ${oldSettings.stress.saturate_read?t('Max','Макс.'):oldSettings.stress.read_rps} / PUT ${oldSettings.stress.saturate_write?t('Max','Макс.'):oldSettings.stress.write_rps}`:oldSettings&&isMaximum(oldSettings)?t('Maximum','Максимум')+' · '+[oldSettings.pulse?.saturate_read?'GET':null,oldSettings.pulse?.saturate_write?'PUT':null].filter(Boolean).join(' / '):oldSettings?.rate_mode==='unlimited'?t('Unlimited reads','Чтение без лимита'):
    (scenario==='stress'?(oldSettings?.stress?.read_rps??0):oldSettings?.rps??0).toLocaleString(locale)+' / '+
    (scenario==='stress'?(oldSettings?.stress?.write_rps??0):oldSettings?.pulse?.write_rps??0).toLocaleString(locale)+' RPS';
  const diagram=scenario==='stress'?<StressPath run={observedRun} settings={stressSettings} topology={currentTopology} active={active}/>:<NetworkDiagram network={settings.network??localNetwork} run={observedRun} topology={currentTopology} scenario={scenario} change={network=>setSettings(s=>({...s,network}))} disabled={settingsLocked}/>;
  return <div className={"stack benchmark-page benchmark-cockpit-page"+(scenario==="read"?" pulse-page":"")} data-mode={scenario}>
    <Heading title={t("Cache Benchmark", "Демонстрация OraCache")} caption={scenario==='read'?t('Compare PostgreSQL with and without OraCache','Сравнение PostgreSQL с кэшем и без него'):scenario==='stress'?t('OraCache stress test · no PostgreSQL','Стресс-тест OraCache · без PostgreSQL'):t('Regional delivery of writes · no PostgreSQL','Доставка записей по регионам · без PostgreSQL')} icon={<BarChart3 size={24} />} action={enabled&&<><button type="button" className="button cockpit-details-button" onClick={()=>{if(detailDrawer.current){detailDrawer.current.open=true;detailDrawer.current.scrollIntoView({block:'start'});detailDrawer.current.querySelector('summary')?.focus();}}}><BarChart3 size={16} aria-hidden="true"/>{t('Details','Детали')}</button><ReportButton run={observedRun}/><RunJournal current={run} prepare={reuseSettings} canPrepare={!settingsLocked&&!reading&&!freshnessBusy&&!!topology}/></>}/>
    {!enabled ? <Panel title={t("Profile demo environment", "Демонстрационный стенд профилей")}><Empty>{config ? t('Benchmark services are not configured. Launch the profile demo stack to enable this page.', 'Сервисы тестирования не настроены. Запустите демонстрационный стенд профилей.') : t('Waiting for console configuration…', 'Ожидание конфигурации консоли…')}</Empty></Panel> : <>
      <div className="cockpit-top-grid">
      <section className="bench-launch cockpit-settings" aria-label={t('Experiment settings','Настройки эксперимента')}>
        <div className="cockpit-settings-heading"><Settings2 size={18} aria-hidden="true"/><h2>{t('Settings','Настройки')}</h2></div>
        <label className="demo-test-mode">{t('Test target','Что тестируем')}<select aria-label={t('Test target','Что тестируем')} value={scenario} disabled={active||reading||freshnessBusy} onChange={e=>setScenario(e.target.value as Scenario)}>
          <option value="read">{t('Compare database and cache','Сравнение БД и кэша')}</option>
          <option value="stress">{t('Cache stress test','Стресс-тест GET / PUT')}</option>
          <option value="replication" disabled={!canReplicate}>{t('Replication check','Проверка репликации')}{!canReplicate&&t(' (2+ regions required)',' (нужно 2+ региона)')}</option>
        </select></label>
        {scenario!=='read'&&<button type="button" className="button demo-stand-route" disabled={active||reading||freshnessBusy} onClick={()=>setScenario('read')}><Settings2 size={15} aria-hidden="true"/>{t('Go to stand settings','К настройкам стенда')}</button>}
        {scenario==='stress'?<StressControls settings={stressSettings} onChange={next=>{initializedStressRegions.current=true;setStressSettings(next);}} topology={currentTopology} locked={settingsLocked||reading||freshnessBusy} valid={valid} validation={validation} hintId={hintId} active={run?.state==='running'} stopping={!!stopping} start={()=>{void start();}} stop={()=>{void stop();}}/>:<>
        <form className={scenario==='read'?'benchmark-form':'benchmark-form replication-form'} onSubmit={e => { e.preventDefault(); void start(); }}>
          {scenario==='read'?<>
          <label className="demo-preset">{t('Scenario','Сценарий')}<select value={currentDemoPreset(settings)} disabled={settingsLocked||reading||freshnessBusy||!topology} onChange={e=>{if(e.target.value)prepareExperiment(e.target.value as DemoPreset);}}><option value="" disabled>{t('Custom settings','Свои настройки')}</option><option value="local_overview">{t('Local database','Локальная БД')}</option><option value="database_wan">{t('Remote database (+60 ms)','Удалённая БД (+60 мс)')}</option><option value="indexed_local">{t('Simple lookup','Простой запрос')}</option><option value="mixed">{t('Mixed workload (200 / 20)','Смешанная (200 / 20)')}</option><option value="intense">{t('High load (10k / 500)','Высокая (10 000 / 500)')}</option></select></label>
          {timed&&<div className="demo-load-mode"><span>{t('Load mode','Нагрузка')}</span><div role="group" aria-label={t('HTTP load mode','Режим нагрузки HTTP')}>{(['fixed','maximum'] as const).map(mode=><button type="button" key={mode} aria-pressed={maximum===(mode==='maximum')} disabled={settingsLocked} onClick={()=>{if(mode==='maximum'&&!maximum){lastFixedTargets.current={read:settings.rps,write:settings.pulse?.write_rps??0};setSettings(s=>maximumDraft(s,s.rps>0||(s.pulse?.write_rps??0)===0,(s.pulse?.write_rps??0)>0));}else if(mode==='fixed'&&maximum){setSettings(s=>fixedDurationDraft(s,lastFixedTargets.current.read,lastFixedTargets.current.write));}}}>{mode==='fixed'?t('Fixed RPS','Заданный RPS'):t('Maximum','Максимум')}</button>)}</div></div>}
          {maximum?<fieldset className="demo-maximum-ops" aria-label={t('Operations at maximum load','Операции на максимуме')} aria-invalid={invalid('saturate_read')||invalid('saturate_write')} aria-describedby={invalid('saturate_read')||invalid('saturate_write')?hintId:undefined} disabled={settingsLocked}><label><input type="checkbox" name="saturate_read" checked={!!settings.pulse?.saturate_read} onChange={e=>setSettings(s=>maximumDraft(s,e.target.checked,!!s.pulse?.saturate_write))}/>{t('Read (GET)','Чтение (GET)')}</label><label><input type="checkbox" name="saturate_write" checked={!!settings.pulse?.saturate_write} onChange={e=>setSettings(s=>maximumDraft(s,!!s.pulse?.saturate_read,e.target.checked))}/>{t('Write (PUT)','Запись (PUT)')}</label></fieldset>:<>
          <label>{t('Read requests / sec','Чтение, запр./с')}<input type="number" name="rps" aria-invalid={invalid('rps')} aria-describedby={invalid('rps')?hintId:undefined} required={!unlimited} min={settings.pulse?0:controls[2].min} max={controls[2].max} step={1} value={unlimited||Number.isNaN(settings.rps)?'':settings.rps} placeholder={unlimited?t('No limit','Без лимита'):undefined} disabled={settingsLocked||unlimited}
            onChange={e=>setSettings(s=>({...s,rps:e.target.valueAsNumber}))}/></label>
          <label>{t('Write requests / sec','Запись, запр./с')}<input type="number" name="write_rps" aria-invalid={invalid('write_rps')} aria-describedby={invalid('write_rps')?hintId:undefined} required={!unlimited} min={0} max={httpLimits.writeRPS} step={1} value={unlimited||Number.isNaN(settings.pulse?.write_rps)?'':settings.pulse?.write_rps??0} disabled={settingsLocked||unlimited} onChange={e=>setSettings(s=>({...s,pulse:{...s.pulse,auto_concurrency:s.pulse?.auto_concurrency??true,write_rps:e.target.valueAsNumber}}))}/></label>
          </>}
          <div className="demo-duration"><label>{t('Duration / stage, s','Длительность этапа, с')}<input name="duration_sec" type="number" min={durationBounds.min} max={durationBounds.max} step={1} required={timed} aria-invalid={invalid('duration_sec')} aria-describedby={invalid('duration_sec')?hintId:undefined} value={duration===undefined||Number.isNaN(duration)?'':duration} placeholder={timed?undefined:t('Legacy','Старый режим')} disabled={settingsLocked} onChange={e=>setSettings(s=>durationDraft(s,e.target.valueAsNumber))}/></label>
          <div role="group" aria-label={t('Duration presets','Длительность этапа')} className="demo-duration-presets">{durationPresets.map(seconds=><button type="button" key={seconds} aria-label={`${seconds} ${t('seconds','секунд')}`} aria-pressed={duration===seconds} disabled={settingsLocked} onClick={()=>setSettings(s=>durationDraft(s,seconds))}>{seconds}</button>)}</div></div>
          {timed?<small className="demo-duration-hint">{maximum?t('Maximum: variable request count. Preparation and verification are additional.','Максимум: число запросов зависит от пропускной способности. Подготовка и проверка отдельно.'):t('Three measured stages; preparation, warm-up and verification are additional.','Три этапа замеров; подготовка, прогрев и проверка отдельно.')}</small>:<small className="demo-duration-hint">{t('Legacy replay · original request count. Choose a duration to switch to timed mode.','Повтор старого прогона · исходное число запросов. Выберите длительность для замера по времени.')}</small>}
          <details className="pulse-more"><summary>{t('Advanced settings','Расширенные настройки')}</summary><div className="pulse-other">
          {!unlimited&&<label>{t('In-flight requests','Одновременные запросы')}<select name="auto_concurrency" disabled={settingsLocked} value={settings.pulse?.auto_concurrency===false?'manual':'auto'} onChange={e=>setSettings(s=>({...s,concurrency:e.target.value==='auto'?defaultSettings.concurrency:s.concurrency,pulse:{...s.pulse,write_rps:s.pulse?.write_rps??0,auto_concurrency:e.target.value==='auto'}}))}><option value="auto">{t('Automatic · up to 256','Авто · до 256')}</option><option value="manual">{t('Manual limit','Ручной лимит')+' · '+profileConcurrencyBounds(settings).min+'–'+profileConcurrencyBounds(settings).max}</option></select></label>}
          <label className="benchmark-view-control">{t("Workload", "Сценарий нагрузки")}<select value={settings.view} disabled={settingsLocked} onChange={e => setSettings(s => ({ ...s, view: e.target.value as View }))}><option value="overview">{t("Profile overview", "Расширенный профиль")}</option><option value="basic">{t("Basic profile", "Базовый профиль")}</option></select></label>
          <label>{t('Profile selection','Выбор профилей')}<select name="access_pattern" aria-invalid={invalid('access_pattern')} value={settings.access_pattern??'hot'} disabled={settingsLocked} aria-describedby="bench-pattern-rule" onChange={event=>setSettings(s=>({...s,access_pattern:event.target.value as AccessPattern}))}>{patterns.map(pattern=><option key={pattern} value={pattern}>{patternName(pattern,t)}</option>)}</select></label>
          <small id="bench-pattern-rule" className="demo-control-help">{patternRule(settings.access_pattern,t)}</small>
          {controls.filter(c=>c.key!=='rps'&&(!timed||c.key!=='requests')&&(c.key!=='concurrency'||unlimited||settings.pulse?.auto_concurrency===false)).map(c => <label key={c.key}>{c.key==='seed'?t('Request sequence number','Номер последовательности запросов'):c.key==='requests'?t('Requests per stage','Запросов на каждый этап'):t(c.title,c.ru)}<input aria-label={c.key==='seed'?t('Request sequence number','Номер последовательности запросов'):undefined} title={c.key==='seed'?t('Same number repeats the same selection of profile IDs.','Один номер повторяет выбор тех же ID профилей.'):undefined} type="number" name={c.key} aria-invalid={invalid(c.key)} required min={c.key==='concurrency'?profileConcurrencyBounds(settings).min:c.min} max={c.key==='concurrency'?profileConcurrencyBounds(settings).max:c.max} step={1} value={Number.isNaN(settings[c.key])?'':settings[c.key]} disabled={settingsLocked}
            onChange={e=>setSettings(s=>({...s,[c.key]:e.target.valueAsNumber}))} aria-describedby={invalid(c.key)?hintId:c.key==='concurrency'?'bench-concurrency-help':undefined}/></label>)}
          {!timed&&<label>{t('Rate mode','Режим нагрузки')}<select name="rate_mode" value={settings.rate_mode??'fixed'} disabled={settingsLocked} onChange={e=>setSettings(s=>({...s,rate_mode:e.target.value as RateMode,rps:e.target.value==='fixed'&&s.rps===0?defaultSettings.rps:s.rps}))}><option value="fixed">{t('Fixed RPS','Фиксированный RPS')}</option><option value="unlimited">{t('Unlimited reads (no writes)','Чтение без лимита (без записи)')}</option></select></label>}
          <small id="bench-concurrency-help" className="demo-control-help">{maximum?t('No RPS cap. Automatic mode adjusts the concurrent worker limit (up to 256); manual mode uses the selected limit.','Без лимита RPS. Авто адаптирует лимит одновременных запросов (до 256); вручную — заданный лимит.'):unlimited?t('Up to 32 simultaneous requests, sent as fast as responses arrive.','До 32 одновременных запросов, без пауз между ответом и следующим запросом.'):t('Auto mode permits up to 256 simultaneous requests; any excess is counted as skipped.','Авто: до 256 одновременных запросов; остальные учитываются как пропущенные.')}</small></div></details>
          </>:<label>{t('Sequential writes','Последовательных записей')}<input type="number" aria-invalid={invalid('writes')} aria-describedby={invalid('writes')?hintId:undefined} min={replicationBounds.min} max={replicationBounds.max} step={1} required value={Number.isNaN(writes)?'':writes} disabled={settingsLocked} onChange={event=>setWrites(event.target.valueAsNumber)}/></label>}
          {scenario==='replication'&&<small className="demo-duration-hint">{t('Sequential writes; 18-minute run deadline. Partial results are retained on timeout.','Последовательные записи; лимит прогона 18 минут. При таймауте частичные результаты сохраняются.')}</small>}
          {run?.state==='running'?<button type="button" className="bench-stop" disabled={!run.id||stopping} onClick={()=>{void stop();}}><Square size={15} aria-hidden="true"/>{stopping?t('Stopping…','Остановка…'):t('Stop run','Остановить прогон')}</button>:
          <button type="submit" className="primary" aria-describedby={launchFeedback?hintId:undefined} disabled={!valid || !available || active || reading || freshnessBusy || !run || !!error}><Play size={16} aria-hidden="true"/>{active ? t('Running…', 'Выполняется…') : scenario==='replication'?t('Measure replication','Проверить репликацию'):t('Compare modes', 'Запустить сравнение')}</button>}
        </form>

        </>}
        <small id={hintId} role="status" aria-live="polite" aria-atomic="true" className="benchmark-launch-feedback">{launchFeedback?t(launchFeedback.en,launchFeedback.ru):null}</small>
        {prepared&&experimentScenario(prepared.source)===scenario&&<div className="benchmark-draft-banner" role="status"><RotateCcw size={16} aria-hidden="true"/><div><strong>{t('Draft from run','Черновик из прогона')} #{prepared.source.id?.slice(0,8)}</strong><small>{t('Review and start manually.','Проверьте настройки и запустите вручную.')} {sameDraftTopology?t('Recorded topology matches the current snapshot.','Текущая топология совпадает с зафиксированной.'):t('Current topology is different or unverified; deployment is unchanged.','Текущая топология отличается или не подтверждена; развёртывание не менялось.')}
          {prepared.removed.length>0&&` · ${t('Unavailable replication targets omitted','Недоступные направления репликации исключены')}: ${prepared.removed.join(', ')}`}
          {prepared.added.length>0&&` · ${t('New targets at zero RTT','Новые направления с нулевой RTT')}: ${prepared.added.join(', ')}`}</small></div><button type="button" className="button" onClick={()=>setPrepared(undefined)}>{t('Dismiss','Скрыть')}</button></div>}

        {stopping&&<p className="bench-stopping" role="status">{t('Waiting for in-flight requests to finish and network delays to be cleared.','Ожидаем завершения активных запросов и сброса сетевых задержек.')}</p>}
        {topologyError&&<Problem>{problemText(topologyError,lang)}</Problem>}
        {error && <Problem>{problemText(error, lang)}</Problem>}
        {startError && <Problem>{problemText(startError, lang)}</Problem>}
        {observedRun?.error && <Problem>{problemText(observedRun.error, lang)}</Problem>}
      </section>
      <div className="bench-instrument cockpit-instrument-shell">
        {recorded&&(retained||draftChanged)&&<div className={'benchmark-retained cockpit-retained demo-record'+(draftChanged?' pulse-provenance':'')}><History size={15} aria-hidden="true"/><div><strong>{draftChanged?t('Previous measurement','Предыдущий замер'):t('Recorded result','Сохранённый результат')} #{recorded.id!.slice(0,8)}</strong><small>{scenario==='replication'?recorded.settings.requests+' '+t('writes','записей'):t('Read/write','Чтение/запись')+' '+oldRate}{scenario==='read'?(isTimed(recorded.settings)?' · '+recorded.settings.pulse!.duration_sec+' '+t('s/stage','с/этап'):'')+' · RTT '+t('DB','БД')+' '+(recorded.settings.network?.db_rtt_ms??0)+' '+t('ms','мс'):''}{draftChanged?' · '+t('New settings have not run yet.','Новые настройки ещё не запускались.'):''}</small></div><Link className="button" to={`/benchmark?scenario=${scenario}&archive=${recorded.id}`}>{t('Open record','Открыть запись')}</Link></div>}
        {scenario==='read'?<PulseDashboard run={observedRun} draft={draft} standLocked={active||reading||freshnessBusy} benchmarkRequest={scenario==='read'&&valid?httpBenchmarkRequest:undefined} network={settings.network??localNetwork} changeNetwork={network=>setSettings(s=>({...s,network}))} networkLocked={settingsLocked} settingsLink={()=>{if(networkDrawer.current){if(detailDrawer.current)detailDrawer.current.open=true;networkDrawer.current.open=true;networkDrawer.current.scrollIntoView({block:'start'});networkDrawer.current.querySelector('summary')?.focus();}}}/>:<CockpitInstrument scenario={scenario} run={observedRun} draft={draft} starting={starting}/>}

      </div>
      {scenario==='read'?null:(      <div className="cockpit-flow-deck">
        <div className="cockpit-flow-map">{diagram}</div>
        <FlowLatencyPanel scenario={scenario} run={observedRun} starting={starting}/>
      </div>)}
      </div>
      <details className="bench-disclosure cockpit-details-drawer" ref={detailDrawer}>
        <summary><span><BarChart3 size={17} aria-hidden="true"/>{t('Detailed measurements','Технический отчёт')}</span><small>{t('All measurements','Все измерения')}</small></summary>
        {scenario==='read'&&<><CockpitInstrument scenario={scenario} run={observedRun} draft={draft} starting={starting}/><FlowLatencyPanel scenario={scenario} run={observedRun} starting={starting}/></>}
        {scenario==='read'&&observedRun?.workload_plan&&<WorkloadPlanSummary key={observedRun.id} plan={observedRun.workload_plan} active={observedRun.state==='running'}/>}
        {scenario==='stress'?<StressResults run={observedRun??draft} detailsOnly/>:scenario==='replication'?<ReplicationMonitor run={observedRun} starting={starting} detailsOnly/>:<>
          <BenchmarkMonitor run={observedRun??draft} starting={starting} detailsOnly/>
          <BenchmarkResults results={observedRun?.results??[]} run={observedRun}/>
        </>}
      {scenario==='read'&&<details ref={networkDrawer} className="bench-disclosure"><summary>{t('Topology diagnostics','Диагностика сети')}</summary>{diagram}</details>}
      <details className="bench-disclosure"><summary><span>{t('Run methodology','Методика прогона')}</span></summary>
      <div className="bench-method">
        {scenario!=='stress'&&<p>{t('Added RTT is split across both directions by a network proxy. The values are configured, not measured ping.','Добавленная задержка RTT разделяется сетевым прокси между направлениями. Это заданные значения, а не измеренный ping.')}</p>}
        {scenario==='stress'?<>
          <p>{t('The generator prepares 128 synthetic read keys before the timed interval. GET uses selected regional Gateways with LocalOnly; PUT uses master and a separate pool of 128 keys. Both are independently paced and run concurrently.','Нагрузчик до замера готовит 128 синтетических ключей чтения. GET идёт в выбранные Gateway с LocalOnly, PUT — в master по отдельному пулу из 128 ключей. Потоки одновременно работают с независимым темпом.')}</p>
          <p>{t('The target is scheduled load, not a capacity promise. Offers without a free slot are dropped, RPC errors and cancellations are separate. No PostgreSQL or HTTP profile traffic and no injected RTT; delivery lag is a separate experiment.','Цель — запланированная нагрузка, не обещание пропускной способности. Предложения без свободного слота пропускаются, RPC-ошибки и отмены учитываются отдельно. Без PostgreSQL, HTTP-профилей и искусственной RTT; отставание доставки проверяется отдельно.')}</p>
        </>:scenario==='replication'?<>
          <p>{t('The generator sends sequential gRPC writes through the master Gateway. Each acknowledged value and revision is checked independently via local-only reads through slave Gateways.','Нагрузчик последовательно выполняет записи gRPC через Gateway master. Подтверждённое значение и ревизия независимо проверяются локальными чтениями через Gateway каждого slave.')}</p>
          <p>{t('ACK latency and observed delivery after ACK are separate measurements. Delivery includes polling and the local reply; no HTTP profile or PostgreSQL traffic is generated.','Задержка ACK и наблюдаемая доставка после ACK — отдельные измерения. Доставка включает опрос и локальный ответ; запросы к сервису профилей и PostgreSQL не выполняются.')}</p>
        </>:<>
        <p>{t('The generator replays the same profile IDs, seed and HTTP endpoint: first PostgreSQL, then an empty cache namespace, then the same warmed keys.','Генератор повторяет те же ID, seed и HTTP-метод: сначала PostgreSQL, затем пустой кэш, затем те же прогретые ключи.')}</p>
        <p className="benchmark-note">{t("Basic profile: one indexed lookup. Profile overview: profile plus related indexed social connections and activity data. Both use real SQL without artificial delays.", "Базовый профиль: один индексный поиск. Расширенный: профиль, связи и активность по индексам. Оба используют реальные SQL-запросы без искусственной задержки.")}</p>
        </>}
        {observedRun?.topology&&<p>{t('Measured topology','Топология замера')}: {observedRun.topology.regions.length} {t('regions','регионов')} · {observedRun.topology.partition_count} {t('shards per region','шардов на регион')} · rev {safeRevision(observedRun.topology.revision)??t('see source','см. JSON')}</p>}
        {observedRun&&<><TopologyObservation run={observedRun}/><NetworkObservations run={observedRun}/></>}
        {observedRun && scenario!=='stress'&&<><p>{observedRun.settings.scenario==='replication'?<>{observedRun.settings.requests} {t('sequential writes','записей последовательно')}{observedRun.replication_plan&&` · ${observedRun.replication_plan.protocol} · ${t('poll','опрос')} ${observedRun.replication_plan.poll_interval_ms} ${t('ms','мс')} · ${t('deadline','таймаут')} ${observedRun.replication_plan.slave_deadline_ms} ${t('ms','мс')}`}</>:<>{viewName(observedRun.settings.view,t)} · {isTimed(observedRun.settings)?`${observedRun.settings.pulse!.duration_sec} ${t('s of offered load/stage','с подачи/этап')}${isMaximum(observedRun.settings)?' · '+t('Maximum','Максимум'):' · '+expectedOffers(observedRun.settings)+' '+t('planned offers','запросов по плану')}`:`${observedRun.settings.requests} ${t('requests per phase','запросов за этап')}`} · {observedRun.settings.pulse?.auto_concurrency?t('Auto · up to 256','Авто · до 256'):observedRun.settings.concurrency} {t('in flight','одновременно')} · {isMaximum(observedRun.settings)?[observedRun.settings.pulse?.saturate_read?'GET':null,observedRun.settings.pulse?.saturate_write?'PUT':null].filter(Boolean).join(' / '):observedRun.settings.rate_mode==='unlimited'?t('Unlimited RPS','Без ограничения RPS'):`${t('target','цель')} ${observedRun.settings.rps} GET/s · ${observedRun.settings.pulse?.write_rps??0} PUT/s`} · seed {observedRun.settings.seed}</>}</p><AppliedNetwork run={observedRun}/></>}
        <p>{scenario==='stress'?t('Successful RPC latency excludes queueing and dropped offers; measured throughput includes the drain. The read and write pools are separate, so the test is not a same-key read-after-write consistency probe.','Задержка успешного RPC не включает пропущенные предложения; фактический RPS включает завершение активных RPC. Пулы чтения и записи отдельные, поэтому это не проверка чтения после записи одного ключа.'):scenario==='replication'?t('Progress counts completed write probes. Delivery percentiles contain only acknowledged, matching local observations; mismatches, timeouts and cancellations are shown separately.','Прогресс — завершённые пробы записи. Перцентили доставки учитывают только подтверждённые совпадающие локальные наблюдения; расхождения, таймауты и отмены отображаются отдельно.'):t('Progress includes database preparation. The comparison chart shows cumulative phase aggregates; the timeline uses real completion windows recorded by the generator. Only successful full HTTP responses enter latency percentiles.','Общий прогресс включает подготовку БД. Сравнение показывает накопленные показатели этапов; динамика строится по реальным интервалам завершения запросов, записанным генератором. В перцентили входят только полные успешные HTTP-ответы.')}</p>
      </div></details>
      {scenario!=='stress'&&<>
      <details className="bench-disclosure"><summary><span>{t('Inspect a profile','Просмотр профиля')}</span><small>{t('Manual HTTP request','Ручной HTTP-запрос')}</small></summary>
        <form className="benchmark-profile" onSubmit={e => { e.preventDefault(); void inspect(); }}>
          <label>{t("Profile ID", "ID профиля")}<input type="number" min={1} max={standGate.profileCount} required value={Number.isNaN(profileID) ? '' : profileID} disabled={active || reading || freshnessBusy} onChange={e => setProfileID(e.target.valueAsNumber)} /></label>
          <label>{t("Profile view", "Вид профиля")}<select value={profileView} disabled={active || reading || freshnessBusy} onChange={e => setProfileView(e.target.value as View)}><option value="overview">{t("Profile overview", "Расширенный профиль")}</option><option value="basic">{t("Basic profile", "Базовый профиль")}</option></select></label>
          <label>{t("Read path", "Путь чтения")}<select value={mode} disabled={active || reading || freshnessBusy} onChange={e => setMode(e.target.value as 'direct' | 'cache')}><option value="direct">{t("Direct PostgreSQL", "Напрямую в PostgreSQL")}</option><option value="cache">{t("Via OraCache", "Через OraCache")}</option></select></label>
          <button disabled={active || reading || freshnessBusy || !run || !!error || !Number.isInteger(profileID) || profileID < 1 || profileID > standGate.profileCount||standGate.blocked}><Search size={16} />{t("Read profile", "Прочитать профиль")}</button>
        </form>
        <p className="benchmark-note benchmark-profile-note">{t("Manual cache reads use their own namespace. Repeat a read to observe MISS → HIT. Inspection is disabled during comparison to keep database counts isolated.", "Ручные чтения используют отдельное пространство ключей. Повторите чтение для перехода MISS → HIT. Просмотр отключён во время сравнения для чистоты счётчиков БД.")}</p>
        {profileError && <Problem>{problemText(profileError, lang)}</Problem>}
        {profile && <div className="benchmark-profile-result"><div className="row"><Badge label={sourceName(profile.source,t)} tone={profile.source === "hit" ? "good" : "neutral"} /><strong>#{profile.id} · {viewName(profile.view, t)}</strong><strong>{t("SQL SELECTs:","SQL SELECT:")} {profile.selects}</strong>{manualKeyLink(profile.cacheKey,profile.region)&&<Link className="button subtle benchmark-inspect-key" to={manualKeyLink(profile.cacheKey,profile.region)!}>{t('Inspect cached key','Открыть ключ в кэше')}<ArrowRight size={14} aria-hidden="true"/></Link>}</div><DemoProfileSummary value={profile.value} bodyBytes={profile.bodyBytes}/><details className="profile-raw-json"><summary>{t('Complete JSON response','Полный JSON-ответ')}</summary><pre tabIndex={0} role="region" aria-label={t('Profile JSON response','JSON-ответ профиля')}>{JSON.stringify(profile.value, null, 2)}</pre></details></div>}
      </details>
      <ProfileFreshness disabled={active||reading||!run||!!error} onBusy={setFreshnessBusy}/>
      </>}
      </details>
    </>}
  </div>;
}
