import { useEffect, useRef, useState } from 'react';
import { ArrowDownUp, ArrowRight, BarChart3, Database, Layers3, Play, Search } from 'lucide-react';
import { api, message, send } from './api';
import type { Config } from './api';
import { Badge, Empty, Heading, Panel, Problem, Table } from './ui';
import './benchmark.css';

type Mode = 'direct' | 'cold' | 'warm';
type View = 'basic' | 'overview';
interface Settings { requests: number; concurrency: number; rps: number; seed: number; view: View }
const viewName = (view?: View) => view === 'overview' ? 'Profile overview' : 'Basic profile';
export interface Result {
  mode: Mode; requests: number; success: number; errors: number;
  duration_ms: number; rps: number; p50_ms: number; p95_ms: number; p99_ms: number;
  db_selects: number; pg_selects: number; hits: number; misses: number; hit_rate: number;
}
interface Run {
  state: 'idle' | 'running' | 'done' | 'error'; phase: string; completed: number; total: number;
  settings: Settings; results: Result[] | null; error?: string;
}
const defaultSettings: Settings = { requests: 1000, concurrency: 8, rps: 200, seed: 42, view: 'overview' };
const controls = [
  { key: 'requests', title: 'Requests / phase', min: 100, max: 5000 },
  { key: 'concurrency', title: 'Concurrent clients', min: 1, max: 32 },
  { key: 'rps', title: 'Target requests/s', min: 20, max: 500 },
  { key: 'seed', title: 'Trace seed', min: 1, max: 2147483647 },
] as const;
const phases = [
  { mode: 'direct', label: '01 · Direct', description: 'PostgreSQL only' },
  { mode: 'cold', label: '02 · Cold cache', description: 'Fresh namespace' },
  { mode: 'warm', label: '03 · Warm cache', description: 'Replay populated keys' },
] as const;
const fmt = (n: number, precision = 0) => n.toLocaleString('en-US', { maximumFractionDigits: precision, minimumFractionDigits: precision });
const qps = (r: Result) => r.duration_ms > 0 ? r.pg_selects * 1000 / r.duration_ms : 0;
const rate = (r: Result) => r.mode === 'direct' ? '—' : `${fmt(r.hit_rate * 100, 1)}%`;
export function resultWarnings(results: Result[]): string[] {
  const warnings: string[] = [];
  if (results.some(r => r.errors > 0)) warnings.push('Some requests failed or returned mismatching data. Latency percentiles cover successful requests only.');
  if (results.some(r => r.db_selects !== r.pg_selects)) warnings.push('Application SELECT count differs from PostgreSQL observations. Other database traffic or measurement errors may affect this run.');
  const direct = results.find(r => r.mode === 'direct');
  const warm = results.find(r => r.mode === 'warm');
  if (direct && warm && direct.success && warm.success && warm.p95_ms >= direct.p95_ms)
    warnings.push('Warm cache was not faster at p95 in this run. Local indexed PostgreSQL reads may be faster than a distributed Raft read; compare database load separately.');
  return warnings;
}
function ComparisonBars({ results, metric, title, unit }: { results: Result[]; metric: (result: Result) => number; title: string; unit: string }) {
  const max = Math.max(0, ...results.map(metric).filter(Number.isFinite));
  return <div className="benchmark-bars"><h3>{title}</h3>
    {phases.map(phase => {
      const result = results.find(r => r.mode === phase.mode);
      const value = result ? metric(result) : NaN;
      const measured = Number.isFinite(value);
      return <div key={phase.mode} className="benchmark-bar-row">
        <span>{phase.label.slice(5)}</span><div className="benchmark-track" aria-hidden="true">
          <div className={`benchmark-fill ${phase.mode}`} style={{ width: measured && max ? `${value / max * 100}%` : '0%' }} />
        </div><strong>{measured ? `${fmt(value, 1)} ${unit}` : '—'}</strong>
      </div>;
    })}
  </div>;
}

export function BenchmarkResults({ results }: { results: Result[] }) {
  const direct = results.find(r => r.mode === 'direct');
  const warm = results.find(r => r.mode === 'warm');
  const comparable = direct && warm && direct.success === direct.requests && warm.success === warm.requests &&
    direct.db_selects === direct.pg_selects && warm.db_selects === warm.pg_selects && direct.pg_selects > 0;
  return <div className="stack">
    <Panel title="Measured results" icon={<BarChart3 size={17} />}>
      {!results.length ? <Empty>No completed phases yet. Start a comparison to see actual measurements.</Empty> : <div className="benchmark-result-body">
        {comparable && <div className="benchmark-summary">
          <span><Database size={20} /> <strong>{fmt((1 - warm.pg_selects / direct.pg_selects) * 100, 1)}%</strong> fewer PostgreSQL SELECTs · warm vs direct</span>
          <span><ArrowDownUp size={20} /> <strong>{fmt(warm.p95_ms, 2)} ms</strong> warm p95 · {fmt(direct.p95_ms, 2)} ms direct</span>
        </div>}
        <div className="benchmark-charts">
          <ComparisonBars results={results} metric={r => r.success ? r.p95_ms : NaN} title="HTTP latency · p95" unit="ms" />
          <ComparisonBars results={results} metric={qps} title="PostgreSQL load · SELECTs/s" unit="/s" />
        </div>
        <Table heads={['Metric', ...phases.map(p => p.label)]}>
          {([
            ['Successful / total', (r: Result) => `${fmt(r.success)} / ${fmt(r.requests)}`],
            ['HTTP p50 (ms)', (r: Result) => r.success ? fmt(r.p50_ms, 2) : '—'],
            ['HTTP p95 (ms)', (r: Result) => r.success ? fmt(r.p95_ms, 2) : '—'],
            ['HTTP p99 (ms)', (r: Result) => r.success ? fmt(r.p99_ms, 2) : '—'],
            ['Actual requests/s', (r: Result) => fmt(r.rps, 1)],
            ['PostgreSQL SELECTs', (r: Result) => fmt(r.pg_selects)],
            ['App SELECTs', (r: Result) => fmt(r.db_selects)],
            ['PostgreSQL SELECTs/s', (r: Result) => fmt(qps(r), 1)],
            ['Cache hit rate', rate],
            ['Cache hits / misses', (r: Result) => r.mode === 'direct' ? '—' : `${fmt(r.hits)} / ${fmt(r.misses)}`],
            ['Errors / mismatches', (r: Result) => fmt(r.errors)],
          ] as const).map(([label, display]) => <tr key={label}><th scope="row">{label}</th>
            {phases.map(p => { const r = results.find(r => r.mode === p.mode); return <td key={p.mode} className="mono">{r ? display(r) : '—'}</td>; })}
          </tr>)}
        </Table>
        <p className="benchmark-note">Full HTTP response latency, measured by the load generator. PostgreSQL counts come from pg_stat_statements; application counts provide an independent check. Lower latency and SELECT rate are better.</p>
      </div>}
    </Panel>
    {resultWarnings(results).map(warning => <Problem key={warning}>{warning}</Problem>)}
  </div>;
}

export function BenchmarkPage({ config }: { config?: Config }) {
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
  const valid = controls.every(c => Number.isInteger(settings[c.key]) && settings[c.key] >= c.min && settings[c.key] <= c.max);
  return <div className="stack benchmark-page">
    <Heading title="Cache Benchmark" caption="Compare real profile reads with and without OraCache." icon={<BarChart3 size={24} />} />
    {!enabled ? <Panel title="Profile demo environment"><Empty>{config ? 'Benchmark services are not configured. Launch the profile demo stack to enable this page.' : 'Waiting for console configuration…'}</Empty></Panel> : <>
      <div className="benchmark-roadmap">
        <div className="benchmark-connector"><Layers3 size={19} /><div><strong>Identical workload</strong><small>Same profile IDs, seed and HTTP endpoint</small></div></div><ArrowRight size={18} />
        {phases.map(p => <div key={p.mode} className={`benchmark-stage ${p.mode}`}><strong>{p.label}</strong><small>{p.description}</small></div>)}
      </div>
      <Panel title="Run comparison" icon={<Play size={16} />} className="benchmark-controls" action={<Badge label={starting ? 'starting' : run?.state ?? 'waiting'} />}>
        <form className="benchmark-form" onSubmit={e => { e.preventDefault(); void start(); }}>
          <label className="benchmark-view-control">Workload<select value={settings.view} disabled={active} onChange={e => setSettings(s => ({ ...s, view: e.target.value as View }))}><option value="overview">Profile overview</option><option value="basic">Basic profile</option></select></label>
          {controls.map(c => <label key={c.key}>{c.title}<input type="number" required min={c.min} max={c.max} step={1} value={Number.isNaN(settings[c.key]) ? '' : settings[c.key]} disabled={active}
            onChange={e => setSettings(s => ({ ...s, [c.key]: e.target.valueAsNumber }))} /></label>)}
          <button type="submit" className="primary" disabled={!valid || active || reading || !run || !!error}><Play size={16} />{active ? 'Running…' : 'Compare modes'}</button>
        </form>
        <p className="benchmark-note">Basic profile: one indexed lookup. Profile overview: profile plus related indexed social connections and activity data. Both use real SQL without artificial delays.</p>
        <div className="benchmark-run-status" aria-live="polite">
          <span>{starting ? 'Starting comparison…' : run?.state === 'running' ? `${run.phase} · ${run.completed} / ${run.total}` : run?.state === 'done' ? 'Comparison complete' : run?.state === 'error' ? 'Comparison failed' : 'Ready when the demo services are available.'}</span>
          {run?.state === 'running' && <progress max={Math.max(1, run.total)} value={run.completed} aria-label="Benchmark progress" />}
          {!!run && run.state !== 'idle' && <small>{viewName(run.settings.view)} · {run.settings.requests} requests per phase · {run.settings.concurrency} concurrent · target {run.settings.rps} RPS · seed {run.settings.seed}</small>}
        </div>
        {error && <Problem>{error}</Problem>}
        {startError && <Problem>{startError}</Problem>}
        {run?.error && <Problem>{run.error}</Problem>}
      </Panel>
      <BenchmarkResults results={run?.results ?? []} />
      <Panel title="Inspect a profile" icon={<Search size={16} />} action={profile && <Badge label={profile.source} />}>
        <form className="benchmark-profile" onSubmit={e => { e.preventDefault(); void inspect(); }}>
          <label>Profile ID<input type="number" min={1} max={10000} required value={Number.isNaN(profileID) ? '' : profileID} disabled={active || reading} onChange={e => setProfileID(e.target.valueAsNumber)} /></label>
          <label>Profile view<select value={profileView} disabled={active || reading} onChange={e => setProfileView(e.target.value as View)}><option value="overview">Profile overview</option><option value="basic">Basic profile</option></select></label>
          <label>Read path<select value={mode} disabled={active || reading} onChange={e => setMode(e.target.value as 'direct' | 'cache')}><option value="direct">Direct PostgreSQL</option><option value="cache">Via OraCache</option></select></label>
          <button disabled={active || reading || !run || !!error || !Number.isInteger(profileID) || profileID < 1 || profileID > 10000}><Search size={16} />Read profile</button>
        </form>
        <p className="benchmark-note benchmark-profile-note">Manual cache reads use their own namespace. Repeat a read to observe MISS → HIT. Inspection is disabled during comparison to keep database counts isolated.</p>
        {profileError && <Problem>{profileError}</Problem>}
        {profile && <div className="benchmark-profile-result"><div className="row"><Badge label={profile.source} /><strong>{viewName(profile.view)}</strong><strong>SQL SELECTs: {profile.selects}</strong></div><pre>{JSON.stringify(profile.value, null, 2)}</pre></div>}
      </Panel>
    </>}
  </div>;
}
