import { useId, type ReactNode } from 'react';
import type { Run, Scenario } from './benchmark';
import { completeEvidence } from './benchmark-repeatability';
import { axisLimit, modes, phaseLabel } from './benchmark-chart-utils';
import { useI18n, type Translate } from './i18n';
import './benchmark-flow-summary.css';

// Deliberately use the real observations, with no animated interpolation or
// simulated curves. All HTTP intervals are relative to their own phase start.
interface FlowPoint {start:number;end:number;value?:number}
interface FlowSeries {id:string;label:string;color:string;points:FlowPoint[];discrete?:boolean}
const graphWidth=360,graphHeight=138;
const measured=(value:number|undefined):number|undefined=>value!==undefined&&Number.isFinite(value)&&value>=0?value:undefined;
const format=(locale:string,n:number|undefined,digits=2)=>n===undefined||!Number.isFinite(n)?'—':n.toLocaleString(locale,{maximumFractionDigits:digits});
const validPoint=(p:FlowPoint)=>Number.isFinite(p.start)&&Number.isFinite(p.end)&&p.start>=0&&p.end>=p.start&&measured(p.value)!==undefined;

/** Steps encode completed windows, gaps never bridge missing samples. */
export function flowIntervalPath(points:readonly FlowPoint[],xMax:number,yMax:number):string {
  let previousEnd:number|undefined;
  const parts:string[]=[];
  for(const p of points){
    if(!validPoint(p)||p.end<=p.start){previousEnd=undefined;continue;}
    const start=graphWidth*p.start/xMax,end=graphWidth*p.end/xMax,y=graphHeight*(1-p.value!/yMax);
    parts.push(`${previousEnd===p.start?'L':'M'} ${start.toFixed(2)} ${y.toFixed(2)} H ${end.toFixed(2)}`);
    previousEnd=p.end;
  }
  return parts.join(' ');
}

function flowSeries(scenario:Scenario,run:Run|undefined,t:Translate):FlowSeries[] {
  if(scenario==='read')return modes.map((mode,index)=>({id:mode,label:phaseLabel(mode,t),color:['base','aqua','mint'][index]!,points:(run?.series?.find(s=>s.mode===mode)?.windows??[]).map(w=>({start:w.start_ms,end:w.end_ms,value:w.success>0?measured(w.p95_ms):undefined}))}));
  if(scenario==='stress')return (['read','write'] as const).map((op,index)=>({id:op,label:op==='read'?'GET':'PUT',color:index===0?'mint':'amber',points:(run?.stress?.windows??[]).map(w=>({start:w.start_ms,end:w.end_ms,value:w[op].success>0?measured(w[op].p95_ms):undefined}))}));
  const writes=run?.write_observations??[];
  const regions=[...new Set([...(run?.topology?.regions.filter(r=>r.role==='slave').map(r=>r.id)??[]),...(run?.replication_results??[]).map(r=>r.region),...writes.flatMap(w=>w.deliveries.map(d=>d.region))])].sort();
  return [{id:'ack',label:t('Master ACK','ACK master'),color:'amber',discrete:true,points:writes.map(w=>({start:w.number,end:w.number,value:w.ack_ok?measured(w.ack_ms):undefined}))},...regions.map((region,index)=>({id:region,label:region,color:['mint','aqua','blue'][index%3]!,discrete:true,points:writes.map(w=>{const d=w.deliveries.find(delivery=>delivery.region===region);return {start:w.number,end:w.number,value:d?.state==='delivered'?measured(d.observed_ms):undefined};})}))];
}

function FlowPlot({series,ordinal,starting}:{series:FlowSeries[];ordinal:boolean;starting:boolean}){
  const {t,locale}=useI18n();
  const title=useId(),desc=useId();
  const all=series.flatMap(s=>s.points),points=all.filter(validPoint),hasData=points.length>0;
  const observedMax=Math.max(0,...all.map(p=>Number.isFinite(p.end)?p.end:0));
  const xMax=ordinal?Math.max(1,observedMax):axisLimit(observedMax/1000)*1000;
  const yMax=axisLimit(Math.max(0,...points.map(p=>p.value!)));
  const fmt=(n:number,digits=2)=>format(locale,n,digits);
  const unit=t('ms','мс');
  const yTicks=[1,.75,.5,.25,0];
  const xTicks=ordinal?(xMax===1?[1]:xMax<=3?Array.from({length:xMax},(_,i)=>i+1):[1,Math.floor(xMax/2),xMax]):[0,xMax/2,xMax];
  return <figure className="flow-latency-figure">
    <figcaption className="flow-latency-caption"><span>{ordinal?t('Latency by write · ms','Задержка по записи · мс'):t('Latency p95 · ms','Задержка p95 · мс')}</span><small>{ordinal?t('Individual observations','Отдельные замеры'):t('Completion windows','Интервалы завершений')}</small></figcaption>
    <div className="flow-latency-plot-layout">
      <div className="flow-latency-y" aria-hidden="true">{yTicks.map(v=><span key={v}>{hasData?fmt(yMax*v):'—'}</span>)}</div>
      <div className="flow-latency-plot">
        <svg viewBox={`0 0 ${graphWidth} ${graphHeight}`} preserveAspectRatio="none" role="img" aria-labelledby={title} aria-describedby={desc}>
          <title id={title}>{ordinal?t('Observed master acknowledgement and slave delivery latency','Наблюдаемая задержка ACK master и доставки slave'):t('Measured latency p95 in milliseconds','Измеренная задержка p95 в миллисекундах')}</title>
          <desc id={desc}>{ordinal?t('Points are successful writes or local delivery observations, at their write number; missing evidence is not interpolated.','Точки — успешные записи или подтверждения локальной доставки по номеру записи; пропуски не интерполируются.'):t('Each line shows successful response p95 over actual completion intervals. HTTP phases start at their own zero time. Missing intervals are not interpolated.','Линии показывают p95 успешных ответов по реальным интервалам завершения. У каждого HTTP-этапа собственный ноль времени. Пропуски не интерполируются.')}</desc>
          <g className="flow-latency-grid" aria-hidden="true">{yTicks.map(v=><line key={v} x1={0} x2={graphWidth} y1={graphHeight*(1-v)} y2={graphHeight*(1-v)}/>)}{[0,.25,.5,.75,1].map(v=><line key={v} x1={graphWidth*v} x2={graphWidth*v} y1={0} y2={graphHeight}/>)}</g>
          {hasData&&series.map(s=><g key={s.id} data-tone={s.color} className="flow-latency-series" data-series={s.id}>
            {s.discrete?s.points.filter(validPoint).map(p=><circle key={p.start} cx={graphWidth*p.start/xMax} cy={graphHeight*(1-p.value!/yMax)} r={2.8} vectorEffect="non-scaling-stroke"><title>{`${s.label} · #${p.start}: ${fmt(p.value!,3)} ${unit}`}</title></circle>):<path d={flowIntervalPath(s.points,xMax,yMax)} fill="none" vectorEffect="non-scaling-stroke"/>}
          </g>)}
        </svg>
        {!hasData&&<div className="flow-latency-empty">{starting?t('Preparing measurement…','Подготовка замера…'):t('No latency samples yet','Пока нет замеров задержки')}</div>}
      </div>
      <div className="flow-latency-x" aria-hidden="true">{(hasData?xTicks:[]).map(v=><span key={v} style={{left:`${100*v/xMax}%`}}>{ordinal?`#${v}`:`${fmt(v/1000)} ${t('s','с')}`}</span>)}</div>
    </div>
    <div className="flow-latency-legend" aria-label={t('Measured series','Измеренные ряды')}>{series.map(s=><span key={s.id} data-tone={s.color}><i aria-hidden="true"/>{s.label}</span>)}</div>
    <p className="flow-latency-note">{ordinal?t('Write ordinal · delivery after master ACK','Номер записи · доставка после ACK master'):t('Time from start of each measured stream or phase','Время от начала каждого измеренного потока или этапа')}</p>
  </figure>;
}

function FlowTable({heads,rows,caption}:{heads:readonly ReactNode[];rows:readonly (readonly ReactNode[])[];caption:string}){
  return <div className="flow-summary-table"><table><caption className="flow-summary-sr">{caption}</caption><thead><tr>{heads.map((h,index)=><th key={index} scope="col">{h}</th>)}</tr></thead><tbody>{rows.map((row,index)=><tr key={index}>{row.map((cell,column)=>column===0?<th key={column} scope="row">{cell}</th>:<td key={column}>{cell}</td>)}</tr>)}</tbody></table></div>;
}
function CompactComparison({scenario,run}:{scenario:Scenario;run?:Run}){
  const {t,locale}=useI18n();
  const n=(v:number|undefined,digits=2)=>format(locale,v,digits),caption=t('Observed comparison','Сравнение замеров');
  const ms=t('ms','мс');
  if(scenario==='read'){
    const phases=modes.map(mode=>{const final=run?.results?.find(r=>r.mode===mode);const live=!final&&run?.state==='running'&&run.live?.mode===mode?run.live:undefined;return {p95:final?.success?measured(final.p95_ms):live?.success?measured(live.p95_ms):undefined,sql:final?final.pg_selects:undefined,rps:final?.rps??live?.rps};});
    const direct=phases[0],warm=phases[2];
    const delta=(a:number|undefined,b:number|undefined)=>run&&completeEvidence(run)&&a!==undefined&&a>0&&b!==undefined?(b/a-1)*100:undefined;
    const deltas=[{label:'HTTP p95',value:delta(direct?.p95,warm?.p95)},{label:'SELECT',value:delta(direct?.sql,warm?.sql)}];
    return <><h3>{caption}</h3><FlowTable caption={caption} heads={[t('Metric','Метрика'),<abbr title="PostgreSQL">PG</abbr>,<abbr title={t('Cold cache','Холодный кэш')}>{t('Cold','Холодн.')}</abbr>,<abbr title={t('Warm cache','Прогретый кэш')}>{t('Warm','Прогрет.')}</abbr>]} rows={[[`p95, ${ms}`,...phases.map(p=>n(p.p95))],['HTTP RPS',...phases.map(p=>n(p.rps,1))],['SELECT',...phases.map(p=>n(p.sql,0))]]}/>
      {deltas.some(d=>d.value!==undefined)&&<div className="flow-verified-deltas"><span>{t('Warm vs PostgreSQL','Прогретый / PostgreSQL')}</span>{deltas.map(d=>d.value===undefined?null:<span key={d.label}>{d.label} <b data-direction={d.value<0?'lower':d.value>0?'higher':'same'}>{d.value>0?'+':''}{n(d.value,1)}%</b></span>)}</div>}
      <small className="flow-summary-hint">{t('PostgreSQL SELECT is measured at phase boundaries.','SELECT PostgreSQL измеряется на границах этапов.')}</small></>;
  }
  if(scenario==='stress'){
    const r=run?.stress?.read,w=run?.stress?.write;
    const configured=(op:'read'|'write')=>run?.settings.stress?.[`${op}_rps`];
    return <><h3>{t('Measured RPC outcomes','Результаты RPC')}</h3><FlowTable caption={caption} heads={[t('Metric','Метрика'),'GET','PUT']} rows={[
      [t('Target RPS','Цель RPS'),n(r?.target_rps??configured('read'),0),n(w?.target_rps??configured('write'),0)],
      [t('Scheduled','Запланировано'),n(r?.scheduled,0),n(w?.scheduled,0)],
      [t('Started','Начато'),n(r?.started,0),n(w?.started,0)],
      [`p99, ${ms}`,n(r?.success?measured(r.p99_ms):undefined),n(w?.success?measured(w.p99_ms):undefined)],
      [t('Cancelled','Отменено'),n(r?.cancelled,0),n(w?.cancelled,0)],
      [t('Not scheduled','Не запланировано'),n(r?.not_scheduled,0),n(w?.not_scheduled,0)],
    ]}/></>;
  }
  const ack=run?.write_ack;
  const regions=[...new Set([...(run?.topology?.regions.filter(r=>r.role==='slave').map(r=>r.id)??[]),...(run?.replication_results??[]).map(r=>r.region)])].sort();
  return <><h3>{t('ACK / delivery','ACK / доставка')}</h3><FlowTable caption={caption} heads={[t('Path','Путь'),`p95, ${ms}`,t('Confirmed / attempts','Подтверждено / попыток')]} rows={[[t('Master ACK','ACK master'),n(ack?.success?measured(ack.p95_ms):undefined),ack?`${n(ack.success,0)} / ${n(ack.attempted,0)}`:'—'],...regions.map(region=>{const r=run?.replication_results?.find(v=>v.region===region);return [region,n(r?.delivered?measured(r.p95_ms):undefined),r?`${n(r.delivered,0)} / ${n(r.attempted,0)}`:'—'];})]}/></>;
}

/** Compact companion to the actual network diagram. Detailed evidence remains
 * available in the existing monitors, archive and export. */
export function FlowLatencyPanel({scenario,run,starting}:{scenario:Scenario;run?:Run;starting:boolean}){
  const {t}=useI18n();
  const observed=!starting&&run&&(run.settings.scenario??'read')===scenario&&run.state!=='idle'?run:undefined;
  const invalid=observed?.state==='error'||observed?.state==='cancelled';
  return <section className="benchmark-flow-latency" aria-label={t('Latency and result comparison','Задержка и сравнение результатов')}>
    <FlowPlot series={flowSeries(scenario,observed,t)} ordinal={scenario==='replication'} starting={starting}/>
    <section className="flow-latency-comparison"><CompactComparison scenario={scenario} run={observed}/>{invalid&&<p className="flow-summary-warning">{t('Incomplete or invalid run · absolute observations only','Неполный или невалидный прогон · только абсолютные замеры')}</p>}</section>
  </section>;
}
