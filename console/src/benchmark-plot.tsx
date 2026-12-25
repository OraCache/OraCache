import {expectedOffers,isTimed,isMaximum} from './benchmark-duration';
import {consistentPhaseCounters} from './benchmark-accounting';
import {completeEvidence,completeReadPhase,readComparisonConstraint} from './benchmark-repeatability';
import {networkEvidence} from './benchmark-network-evidence';
import {NetworkObservationBadge} from './benchmark-network-observations';
import { TopologyObservationBadge } from './benchmark-topology-observation';
import { LatencyDistributionPanel } from './benchmark-distribution';
import { useState, type ReactNode } from 'react';
import type { LiveMeasurement, Result, Run } from './benchmark';
import { useI18n, type Translate } from './i18n';
import { axisLimit, modes, phaseLabel, type Phase } from './benchmark-chart-utils';
import { PhaseTimeline } from './benchmark-timeline';
import { patternName } from './benchmark-workload';
import { PGWorkPanel, pgWorkValue } from './benchmark-pgwork';
export { axisLimit, phaseLabel, type Phase } from './benchmark-chart-utils';

const metrics = ['latency', 'rps', 'sql', 'qps', 'hits', 'errors'] as const;
export type Metric = typeof metrics[number];
const metricLabel = (m: Metric, t: Translate) => ({ latency: t('Latency', 'Задержка'), rps: 'HTTP RPS', sql: 'SQL / 100', qps: 'PG QPS', hits: t('Hit rate', 'Попадания'), errors: t('Errors', 'Ошибки') })[m];
const metricUnit = (m: Metric, t: Translate) => ({ latency: t('ms', 'мс'), rps: t('req/s', 'запр/с'), sql: t('SELECT / 100 successful requests', 'SELECT на 100 успешных запросов'), qps: t('PostgreSQL SELECTs/s','SELECT в PostgreSQL/с'), hits: '%', errors: t('requests', 'запросов') })[m];
const number = (locale: string, value: number, precision = 0) => value.toLocaleString(locale, {maximumFractionDigits:precision, minimumFractionDigits:precision});

type Reading = {mode:Phase; live?: LiveMeasurement; final?: Result};
function reading(run: Run | undefined, mode: Phase): Reading {
  const final = run?.results?.find(r => r.mode === mode);
  const live = !final && run?.state === 'running' && run.phase === mode && run.live?.mode === mode && run.live.completed > 0 ? run.live : undefined;
  return {mode, final, live};
}
export function plottedValue(metric:Metric, row:Reading): number | undefined {
  const s = row.final ?? row.live;
  if (!s) return undefined;
  if (metric === 'latency') return s.success ? s.p95_ms : undefined;
  if (metric === 'rps') return s.rps;
  // pg_stat_statements is sampled at phase boundaries, never synthesized live.
  if (metric === 'qps') return row.final && row.final.duration_ms>0 ? 1000*row.final.pg_selects/row.final.duration_ms : undefined;
  if (metric === 'errors') return s.errors;
  if (metric === 'hits') { const total = (s.hits ?? 0) + (s.misses ?? 0); return s.mode !== 'direct' && total > 0 ? 100 * (s.hits ?? 0) / total : undefined; }
  // Header counts are defined on successful responses only. Only compare with
  // the complete service counters when every response is valid and PG agrees.
  if(row.final?.pulse?.accounting)return row.final.success>0&&consistentPhaseCounters(row.final)?100*row.final.pg_selects/row.final.success:undefined;
  if (!s.success || s.errors || s.db_selects == null || (row.final && row.final.db_selects !== row.final.pg_selects)) return undefined;
  return 100 * s.db_selects / s.success;
}
// The gauge follows only the active measured phase, never the warmup or
// a previous phase while the next one is starting. An unavailable rate is not zero.
export function gaugeReading(run?:Run, starting=false) {
  const unlimited=run?.settings.rate_mode==='unlimited'||!!run&&isMaximum(run.settings);
  const target=unlimited?undefined:run?.settings.rps || 200;
  const live=run?.state==='running' && run.live?.mode===run.phase && run.live.completed>0 ? run.live : undefined;
  const final=run?.state==='done' || run?.state==='error' || run?.state==='cancelled' ? run.results?.at(-1) : undefined;
  const sample=starting ? undefined : live??final;
  const measured=sample && Number.isFinite(sample.rps) && sample.rps>=0 ? sample.rps : undefined;
  const observed=(run?.results??[]).reduce((max,r)=>Number.isFinite(r.rps)?Math.max(max,r.rps):max,0);
  const max=axisLimit(Math.max((target??0)*1.25,measured??0,unlimited?observed:0));
  return {target, unlimited, max, scaleKnown:!unlimited||measured!==undefined||observed>0, measured, mode:sample?.mode, live:!starting && !!live, final:!starting && !!final};
}

function RpsGauge({run,starting}:{run?:Run;starting:boolean}) {
  const {t,locale}=useI18n();
  const g=gaugeReading(run,starting);
  const rotate=(value:number)=>-90+180*value/g.max;
  const phase=g.mode ? phaseLabel(g.mode,t) : undefined;
  const status=phase && g.live ? t('Live phase average','Среднее текущего этапа')
    : phase && g.final ? t('Last completed phase','Последний завершённый этап') : t('Awaiting measured data','Ожидание замера');
  return <section className="rps-gauge" aria-label={t('Measured throughput','Измеренная пропускная способность')} data-state={g.live?'live':g.final?'final':'waiting'}>
    <svg viewBox="0 0 200 104" aria-hidden="true">
      <path d="M 28 82 A 72 72 0 0 1 172 82" className="rps-arc"/>
      {Array.from({length:11},(_,i)=><line key={i} x1={100} y1={10} x2={100} y2={i%5===0?19:15} transform={`rotate(${-90+i*18} 100 82)`} className={i%5===0?'rps-tick major':'rps-tick'}/>)}
      {g.target!==undefined&&<g transform={`rotate(${rotate(g.target)} 100 82)`}><path d="M 96 4 L 104 4 L 100 10 Z" className="rps-target"/></g>}
      {g.measured!==undefined && <g className="benchmark-needle" style={{transform:`rotate(${rotate(g.measured)}deg)`}}><path d="M 95 82 L 100 22 L 105 82 Z" /><circle cx={100} cy={82} r={5}/></g>}
      <text x="28" y="100" textAnchor="middle">0</text><text x="172" y="100" textAnchor="middle">{g.scaleKnown?number(locale,g.max):'—'}</text>
    </svg>
    <div className="rps-gauge-value"><strong>{g.measured===undefined?'—':number(locale,g.measured,1)}</strong><span>RPS</span></div>
    <div className="rps-gauge-target">{g.unlimited?t('Unlimited RPS · auto scale','Без лимита RPS · автошкала'):<><i aria-hidden="true"/>{t('Target','Цель')} {number(locale,g.target??200)}</>}</div>
    <small>{status}{phase && ` · ${phase}`}</small>
    <ol className="rps-gauge-phases" aria-label={t('Measurement phases','Этапы измерения')}>
      {modes.map(mode=>{
        const row=reading(run,mode);
        const active=!starting&&run?.state==='running'&&run.phase===mode&&!row.final;
        const final=!starting?row.final:undefined;
        const live=active?row.live:undefined;
        const broken=final&&!completeReadPhase(final,run?(expectedOffers(run.settings)??final.requests):final.requests);
        const partial=run?.state==='cancelled'?run.series?.find(s=>s.mode===mode&&s.partial):undefined;
        const stopped=run?.state==='cancelled' && run.phase===mode && !final;
        const state=broken?'error':final?'measured':active?'active':stopped?'stopped':'waiting';
        const label=broken?t('Errors','Ошибки'):final?t('Measured','Измерено'):active?t('Measuring','Измерение'):stopped?t('Stopped','Остановлен'):t('Pending','Ожидает');
        const count=final?final.requests:live?.completed??partial?.windows.reduce((sum,w)=>sum+w.completed,0);
        const total=run?expectedOffers(run.settings):final?.requests;
        return <li key={mode} data-state={state}>
          <span className="rps-step-marker" aria-hidden="true">{broken?'!':final?'✓':active?'●':stopped?'■':'○'}</span>
          <strong>{phaseLabel(mode,t)}</strong>
          <small title={label}>{count!==undefined&&total!==undefined?`${number(locale,count)} / ${number(locale,total)}`:label}<span className="rps-step-sr">{count!==undefined?` · ${label}`:''}</span></small>
        </li>;
      })}
    </ol>
  </section>;
}
function signature(value: number, locale: string) { return value === 0 ? '0%' : `${value > 0 ? '+' : '−'}${number(locale, Math.abs(value), 1)}%`; }

export function PhasePlot({run,starting=false,network,detailsOnly=false}:{run?:Run;starting?:boolean;network?:ReactNode;detailsOnly?:boolean}) {
  const {t,locale} = useI18n();
  const [metric, setMetric] = useState<Metric>('latency');
  const rows = modes.map(mode=>reading(run, mode));
  const baseline = rows[0]!;
  const current = [...rows].reverse().find(row=>row.final || row.live);
  const comparing = current && current.mode !== 'direct' && baseline.final ? current : undefined;
  // A failed/cancelled or otherwise invalid terminal run can expose its
  // absolute readings but must not present them as a relative performance win.
  const comparable=!!run&&!!comparing&&(run.state==='done'?completeEvidence(run):
    run.state==='running'&&!isTimed(run.settings)&&!starting&&!run.cancel_requested&&run.topology_status!=='changed'&&run.topology_status!=='unavailable'&&networkEvidence(run)!=='failed'&&
    completeReadPhase(baseline.final,expectedOffers(run.settings)??0)&&run.results?.every(r=>completeReadPhase(r,expectedOffers(run.settings)??0))===true&&
    (comparing.final?completeReadPhase(comparing.final,expectedOffers(run.settings)??0):!!comparing.live&&comparing.live.errors===0&&comparing.live.success===comparing.live.completed));
  const change = (m:Metric) => {
    if (!comparable || !comparing) return undefined;
    const a=plottedValue(m, baseline), b=plottedValue(m, comparing);
    return a != null && Number.isFinite(a) && a > 0 && b != null && Number.isFinite(b) && b>=0 ? (b/a-1)*100 : undefined;
  };
  const deltaP95 = change('latency'), deltaSQL = change('sql');
  const pgA=pgWorkValue(baseline.final,'execution'),pgB=pgWorkValue(comparing?.final,'execution');
  const deltaPG=comparable&&pgA!==undefined&&pgA>0&&pgB!==undefined?(pgB/pgA-1)*100:undefined;
  const hasPG=!!run?.results?.some(result=>result.pg_work||result.pg_work_issue);
  const values = rows.map(r=>plottedValue(metric,r));
  const ceiling = metric === 'hits' ? 100 : axisLimit(Math.max(0,...values.map(v=>v??0),...rows.map(r=>metric==='latency' && r.final?.success ? r.final.p99_ms : 0)));
  const phaseProgress = run?.total ? Math.min(100,100*run.completed/run.total) : undefined;
  const hasData = rows.some(r=>r.final || r.live);
  const status = starting ? t('Starting…','Запуск…') : run?.state==='running'&&run.cancel_requested?t('Stopping…','Остановка…'):run?.state==='cancelled'?t('Run stopped','Прогон остановлен'):run?.phase === 'warming_db' && run.state==='running' ? t('Preparing database','Подготовка базы данных') : run?.state==='done' ? (readComparisonConstraint(run)==='maximum'?t('Maximum measured · variable volume','Максимум измерен · разный объём'):completeEvidence(run)?t('Comparison complete','Сравнение завершено'):t('Result unverified','Результат не подтверждён')) : run?.state==='error' ? t('Comparison failed','Ошибка сравнения') : run?.state==='running' ? t('Measuring','Идёт измерение') : t('Ready','Готово');
  const single = current?.final ?? current?.live;
  const count = current?.final?.requests ?? current?.live?.completed;
  const unit = metricUnit(metric,t);
  const comparisonPanel=<aside className="instrument-comparison">
      <div className="instrument-deltas">
      <h3>{comparing ? `${phaseLabel(comparing.mode,t)} ${t('vs direct','/ напрямую')}` : t('Compared with direct reads','Сравнение с прямым чтением')}</h3>
      <div className="instrument-delta"><span>HTTP p95</span><strong data-direction={deltaP95==null?'':deltaP95<0?'lower':deltaP95>0?'higher':''}>{deltaP95==null?'—':signature(deltaP95,locale)}</strong></div>
      <div className="instrument-delta"><span>{'SQL / 100'}</span><strong data-direction={deltaSQL==null?'':deltaSQL<0?'lower':deltaSQL>0?'higher':''}>{deltaSQL==null?'—':signature(deltaSQL,locale)}</strong></div>
      {hasPG&&<div className="instrument-delta pg-live-delta"><span>{t('PG SELECT ms / 100','PG SELECT мс / 100')}</span><strong data-direction={deltaPG==null?'':deltaPG<0?'lower':deltaPG>0?'higher':''}>{deltaPG==null?'—':signature(deltaPG,locale)}</strong></div>}
      <small>{(run?.state==='error'||run?.state==='cancelled'||(comparing&&!comparable))?t('Comparison unverified; absolute readings only.','Сравнение не подтверждено; только абсолютные значения.') : !comparing?t('Available from the second phase.','Появится со второго этапа.') : run?.state==='running'?t('Preliminary until final validation.','Предварительно до итоговой проверки.') : t('Measured phases. Lower is better.','Завершённые этапы. Меньше — лучше.')}</small></div>
    </aside>;
  return <section className={detailsOnly?"cockpit-advanced-instrument":"bench-instrument"} aria-label={detailsOnly?t("Detailed phase telemetry","Детальные метрики этапов"):undefined} aria-labelledby={detailsOnly?undefined:"bench-telemetry"}>
    {!detailsOnly&&<><header className="instrument-header"><div><h2 id="bench-telemetry">{t('Run telemetry','Телеметрия прогона')}</h2><span className="instrument-status" role="status"><i aria-hidden="true" data-live={run?.state==='running'}/>{status}</span></div>
      <div className="instrument-progress"><strong>{phaseProgress == null ? '—' : `${number(locale,phaseProgress)}%`}</strong><progress aria-label={t('Overall benchmark progress','Общий прогресс тестирования')} value={phaseProgress??0} max="100"/></div></header>
    <div className={network?"instrument-live-row read-live-row":"instrument-live-row read-live-row gauge-only"}>{network}<div className="instrument-live-side"><RpsGauge run={run} starting={starting}/>
    {comparisonPanel}
    </div></div></>}
    {detailsOnly&&comparisonPanel}
    <div className="instrument-grid"><div className="instrument-plot">
      <div className="instrument-options" role="group" aria-label={t('Chart metric','Показатель графика')}>{metrics.map(m=><button type="button" aria-pressed={metric===m} key={m} onClick={()=>setMetric(m)}>{metricLabel(m,t)}</button>)}</div>
      <div className="instrument-chart" aria-label={metricLabel(metric,t)}>
        <div className="plot-head"><span>{t('Read path','Путь чтения')}</span><span>{metric==='latency' ? t('HTTP latency · ms','Задержка HTTP · мс') : unit}</span><span>{metric==='latency' ? 'p95' : metric==='sql' ? 'SQL / 100' : metric==='rps' ? 'RPS' : metric==='qps' ? 'QPS' : metric==='hits' ? '%' : t('Count','Всего')}</span></div>
        {rows.map((row,i)=>{const v = values[i], result=row.final; const pos = (x:number)=>`${100*Math.min(1,Math.max(0,x/ceiling))}%`;
          return <div key={row.mode} className={`phase-band ${row.mode}`} data-state={row.final?'final':row.live?'live':'waiting'}>
            <div className="band-label"><span className="band-number">0{i+1}</span><div><strong>{phaseLabel(row.mode,t)}</strong><small>{row.final?t('Measured','Измерено'):row.live?t('In progress','Идёт замер'):t('Pending','Ожидает')}</small></div></div>
            <div className="band-rail" aria-hidden="true">{v!=null && <><div className="band-fill" style={{transform:`scaleX(${v/ceiling})`}}/><span className="band-tip" style={{left:pos(v)}}/></>}
              {metric==='latency' && result && result.success>0 && <><i className="band-whisker" style={{left:pos(result.p50_ms),width:pos(result.p99_ms-result.p50_ms)}}/><i className="band-mark p50" style={{left:pos(result.p50_ms)}}/><i className="band-mark p99" style={{left:pos(result.p99_ms)}}/></>}
            </div>
            <strong className="band-value" title={metric==='latency' && result?.success ? `p50: ${number(locale,result.p50_ms,2)} · p95: ${number(locale,result.p95_ms,2)} · p99: ${number(locale,result.p99_ms,2)} ${unit}`:undefined}>{v==null?'—':number(locale,v,metric==='latency'?2:metric==='errors'?0:1)}</strong>
          </div>;})}
        <div className="plot-axis" aria-hidden="true"><div>{[0,1,2,3,4].map(tick=><span key={tick}>{(tick*ceiling/4).toLocaleString(locale,{maximumSignificantDigits:3})}</span>)}</div></div>
      </div>
      <p className="plot-caption">{metric==='latency' ? t('Bar: p95. End marks: p50 and p99 once a phase finishes.', 'Полоса: p95. Засечки: p50 и p99 завершённого этапа.') : metric==='sql' ? t('Live: response counters. Final: application and PostgreSQL counts must agree.', 'В процессе: счётчики ответов. Итог: сверка приложения с PostgreSQL.') : metric==='qps' ? t('PostgreSQL counters from pg_stat_statements, available after each phase.', 'Счётчики pg_stat_statements доступны после каждого завершённого этапа.') : metric==='hits' ? t('HIT / (HIT + MISS). Direct reads bypass the cache.', 'HIT / (HIT + MISS). При прямом чтении кэш не участвует.') : metric==='rps' ? t('Completed HTTP requests per second, including errors.', 'Завершённые HTTP-запросы в секунду, включая ошибки.') : t('Failed HTTP requests or responses that differ from the baseline.', 'Ошибки HTTP или несовпадения с эталонным ответом.')}</p>
    </div></div>
    {!starting&&hasPG&&<PGWorkPanel results={run?.results??[]}/>}
    {!starting&&<LatencyDistributionPanel results={run?.results??[]}/>}
    {!starting && !!run?.series?.length && <PhaseTimeline series={run.series} metric={metric}/>}
    {run && run.state!=='idle' && <div className="instrument-config">{run.settings.view==='basic'?t('Basic profile','Базовый профиль'):t('Profile overview','Расширенный профиль')} · {isTimed(run.settings)?`${run.settings.pulse!.duration_sec} ${t('s offered/stage','с подачи/этап')}${isMaximum(run.settings)?' · '+t('Maximum','Максимум'):' · '+number(locale,expectedOffers(run.settings)??0)+' '+t('planned offers','запросов по плану')}`:`${number(locale,run.settings.requests)} ${t('requests per phase','запросов за этап')}`} · {patternName(run.settings.access_pattern,t)} · {isMaximum(run.settings)?[run.settings.pulse?.saturate_read?'GET':null,run.settings.pulse?.saturate_write?'PUT':null].filter(Boolean).join(' / '):run.settings.rate_mode==='unlimited'?t('Unlimited RPS','Без ограничения RPS'):`${t('Target','Цель')} ${number(locale,run.settings.rps)} RPS`} · {number(locale,run.settings.concurrency)} {t('in flight max.','макс. параллельно')} · seed {run.settings.seed} · RTT {Object.values({client:run.settings.network?.client_rtt_ms??0,cache:run.settings.network?.cache_rtt_ms??0,db:run.settings.network?.db_rtt_ms??0}).join(' / ')} {t('ms','мс')}{Object.keys(run.settings.network?.replication_rtt_ms??{}).length>0&&` · ${t('repl RTT','RTT репл.')} ${Object.entries(run.settings.network?.replication_rtt_ms??{}).map(([id,ms])=>id+' '+ms).join(' / ')} ${t('ms','мс')}`}{run.topology&& ` · ${run.topology.regions.length} ${t('regions','регионов')} · ${run.topology.partition_count} ${t('shards per region','шардов/регион')}`} {run.topology&&<TopologyObservationBadge run={run}/>} <NetworkObservationBadge run={run}/></div>}
    <footer className="instrument-readout"><b>{current?phaseLabel(current.mode,t):t('Phase','Этап')}</b><span>{t('Requests','Запросы')} <strong>{count==null?'—':number(locale,count)}</strong></span><span>HTTP p95 <strong>{single?.success?`${number(locale,single.p95_ms,2)} ${t('ms','мс')}`:'—'}</strong></span><span>RPS <strong>{single?number(locale,single.rps,1):'—'}</strong></span><span>{t('Errors','Ошибки')} <strong>{single?number(locale,single.errors):'—'}</strong></span>{!hasData && <small>{t('No latency measured yet','Задержка ещё не измеряется')}</small>}</footer>
  </section>;
}
