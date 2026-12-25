import { useState } from 'react';
import { Activity, RotateCcw } from 'lucide-react';
import type { PhaseSeries, PhaseWindow } from './benchmark';
import type { Metric } from './benchmark-plot';
import { axisLimit, modes, phaseLabel } from './benchmark-chart-utils';
import { useI18n, type Translate } from './i18n';

const chartWidth = 1000;
const chartHeight = 180;

/** Return an observed reading only: missing latency and PG phase-only counters stay absent. */
export function timelineValue(metric: Metric, window: PhaseWindow, mode: PhaseSeries['mode']): number | undefined {
  switch (metric) {
    case 'latency': return window.success>0 ? window.p95_ms : undefined;
    case 'rps': return window.rps;
    case 'sql': return window.success>0 && window.errors===0 ? 100*window.response_selects/window.success : undefined;
    case 'hits': return mode!=='direct' && window.hits+window.misses>0 ? 100*window.hits/(window.hits+window.misses) : undefined;
    case 'errors': return window.errors;
    case 'qps': return undefined; // PostgreSQL SELECTs are observed at phase boundaries only.
  }
}

/** Draw measured intervals as steps, with a gap where no meaningful sample exists. */
export function timelinePath(series: PhaseSeries, metric: Metric, timeMax: number, valueMax: number): string {
  let previousEnd: number | undefined;
  const parts: string[] = [];
  for (const window of series.windows) {
    const value = timelineValue(metric,window,series.mode);
    if (value===undefined || !Number.isFinite(value)) {
      previousEnd=undefined;
      continue;
    }
    const start=chartWidth*window.start_ms/timeMax;
    const end=chartWidth*window.end_ms/timeMax;
    const y=chartHeight*(1-Math.max(0,Math.min(1,value/valueMax)));
    parts.push(`${previousEnd===window.start_ms?'L':'M'} ${start.toFixed(2)} ${y.toFixed(2)} H ${end.toFixed(2)}`);
    previousEnd=window.end_ms;
  }
  return parts.join(' ');
}

const description=(metric:Metric,t:Translate)=> ({
  latency:t('Successful HTTP p95','p95 успешных HTTP'),
  rps:t('Completed HTTP requests/s','Завершённые HTTP-запросы/с'),
  sql:t('Response SELECT / 100 successful requests','SELECT из ответов / 100 успешных запросов'),
  hits:t('Cache hit rate','Доля попаданий в кэш'),
  errors:t('Failed or mismatching requests','Ошибки или расхождения'),
  qps:t('PostgreSQL SELECTs/s','SELECT в PostgreSQL/с'),
})[metric];
const unit=(metric:Metric,t:Translate)=>({
  latency:t('ms','мс'),rps:'RPS',sql:'SQL / 100',hits:'%',errors:t('requests','запр.'),qps:'QPS'
})[metric];

function intervalAt(series: PhaseSeries | undefined, at: number): PhaseWindow | undefined {
  const windows=series?.windows;
  if (!windows?.length) return undefined;
  return windows.find(w=>at>=w.start_ms && (at<w.end_ms || w===windows.at(-1)&&at===w.end_ms));
}

export function PhaseTimeline({series,metric}:{series:readonly PhaseSeries[];metric:Metric}) {
  const {t,locale}=useI18n();
  const [selected,setSelected]=useState<number>();
  const duration=Math.max(0,...series.map(s=>s.windows.at(-1)?.end_ms??0));
  const intervals=series.map(s=>s.interval_ms).filter(v=>v>0);
  const step=intervals.length?Math.min(...intervals):1000;
  const maxIndex=Math.max(0,Math.ceil(duration/step)-1);
  const index=Math.min(selected??maxIndex,maxIndex);
  const sampleTime=Math.min(duration,index*step+Math.min(step/2,(duration-index*step)/2));
  const xMax=axisLimit(duration/1000)*1000;
  const values=series.flatMap(s=>s.windows.map(w=>timelineValue(metric,w,s.mode))).filter((v):v is number=>v!==undefined&&Number.isFinite(v));
  const yMax=metric==='hits'?100:axisLimit(Math.max(0,...values));
  const num=(v:number,precision=3)=>v.toLocaleString(locale,{maximumSignificantDigits:precision});
  const u=unit(metric,t);
  const endTimeLabel=`${num(index*step/1000)}–${num(Math.min(duration,(index+1)*step)/1000)} ${t('s','с')}`;
  if (metric==='qps') return <section className="phase-timeline timeline-unavailable"><Activity size={18} aria-hidden="true"/><div><h3>{t('Measured timeline','Динамика замеров')}</h3><p>{t('PostgreSQL counters are sampled at phase boundaries. Use the phase comparison for PG QPS.','Счётчики PostgreSQL измеряются на границах этапов. PG QPS доступен в сравнении этапов.')}</p></div></section>;
  return <section className="phase-timeline" aria-label={t('Measured timeline','Динамика замеров')} data-interval-count={series.reduce((sum,s)=>sum+s.windows.length,0)}>
    <header className="timeline-header"><div><h3><Activity size={17} aria-hidden="true"/>{t('Measured timeline','Динамика замеров')}</h3><p>{description(metric,t)} · {u} · {t('elapsed time within each phase','время от начала каждого этапа')}</p></div>
      <span className="timeline-window-label">{t('Interval up to','Интервал до')} {num(step/1000)} {t('s','с')}</span></header>
    {!values.length ? <div className="timeline-no-data">{t('No usable samples for this metric yet.','Пока нет пригодных замеров этого показателя.')}</div> :
      <div className="timeline-plot-layout">
        <div className="timeline-axis-y" aria-hidden="true">{[1,.75,.5,.25,0].map(v=><span key={v}>{num(yMax*v)}</span>)}</div>
        <div className="timeline-graph">
          <svg viewBox={`0 0 ${chartWidth} ${chartHeight}`} preserveAspectRatio="none" role="img" aria-label={`${description(metric,t)} · ${u}`}>
            <g className="timeline-grid">{[0,.25,.5,.75,1].map(tick=><g key={tick}><line x1={0} x2={chartWidth} y1={tick*chartHeight} y2={tick*chartHeight}/><line x1={tick*chartWidth} x2={tick*chartWidth} y1={0} y2={chartHeight}/></g>)}</g>
            {series.map(s=><path key={s.mode} className={`timeline-line ${s.mode}`} d={timelinePath(s,metric,xMax,yMax)} fill="none" data-mode={s.mode}/>)}
            <line className="timeline-cursor" x1={chartWidth*sampleTime/xMax} x2={chartWidth*sampleTime/xMax} y1={0} y2={chartHeight}/>
          </svg>
          <div className="timeline-axis-x" aria-hidden="true">{[0,.25,.5,.75,1].map(tick=><span key={tick}>{num(tick*xMax/1000)} {t('s','с')}</span>)}</div>
        </div>
      </div>}
    {duration>0 && <div className="timeline-cursor-controls"><label>{t('Inspect interval','Просмотр интервала')} <strong>{endTimeLabel}</strong><input type="range" min={0} max={maxIndex} step={1} value={index} aria-valuetext={endTimeLabel} disabled={maxIndex===0} onChange={event=>setSelected(event.target.valueAsNumber)}/></label>
      {selected!==undefined&&<button type="button" className="bare" onClick={()=>setSelected(undefined)}><RotateCcw size={14} aria-hidden="true"/>{t('Follow latest','Последний интервал')}</button>}</div>}
    <div className="timeline-readout">{modes.map(mode=>{
      const s=series.find(item=>item.mode===mode), w=intervalAt(s,sampleTime);
      const value=w?timelineValue(metric,w,mode):undefined;
      return <div key={mode} className={mode}><span className="timeline-mode"><i aria-hidden="true"/>{phaseLabel(mode,t)}{s?.partial&&<small>{t('Partial','Частично')}</small>}</span>
        <strong>{value===undefined?'—':num(value)} {value!==undefined&&u}</strong><small>{w? `${w.completed} ${t('completed','завершено')} · ${w.errors} ${t('errors','ошибок')}` :t('No sample in this interval','Нет замера в интервале')}</small></div>;
    })}</div>
    <p className="timeline-note">{t('Real request completions grouped into non-overlapping windows; unfinished periods and missing latency are not interpolated.','Реальные завершения запросов по неперекрывающимся интервалам; отсутствующие значения не интерполируются.')}{metric==='sql'&&' '+t('Counts are from successful response headers, not PostgreSQL telemetry.','Счётчики из успешных HTTP-ответов, а не измерения PostgreSQL.')}</p>
  </section>;
}
