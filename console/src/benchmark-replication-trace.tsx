import { useState } from 'react';
import { ArrowRight, Check, Clock3, GitBranch, Layers3, Monitor, RotateCcw, X } from 'lucide-react';
import type { Run } from './benchmark';
import type { BenchmarkTopology } from './benchmark-topology';
import { axisLimit } from './benchmark-chart-utils';
import { useI18n, type Translate } from './i18n';

type DeliveryState='not_attempted'|'delivered'|'mismatch'|'timeout';
interface DeliveryObservation { readonly region:string; readonly state:DeliveryState; readonly observed_ms?:number }
export interface WriteObservation {readonly number:number;readonly ack_ms?:number;readonly ack_ok:boolean;readonly deliveries:readonly DeliveryObservation[]}
type CellState=DeliveryState|'ack_failed'|'pending';
type Cell = {readonly state:CellState;readonly ms?:number};
const stateName=(state:CellState,t:Translate)=> ({
  delivered:t('Confirmed','Подтверждено'),mismatch:t('Mismatch','Расхождение'),timeout:t('Timeout','Таймаут'),
  not_attempted:t('Not attempted','Не проверялось'),ack_failed:t('ACK failed','Ошибка ACK'),pending:t('Pending','Ожидает')
})[state];
export function traceCell(write:WriteObservation|undefined,region?:string):Cell {
  if(!write)return {state:'pending'};
  if(!region)return write.ack_ok?{state:'delivered',ms:write.ack_ms}:{state:'ack_failed'};
  const delivery=write.deliveries.find(item=>item.region===region);
  return delivery?{state:delivery.state,ms:delivery.state==='delivered'?delivery.observed_ms:undefined}:{state:'not_attempted'};
}

/** Show the path actually measured during the replication scenario, not HTTP traffic. */
export function ReplicationPath({topology,run,motion}:{topology?:BenchmarkTopology;run?:Run;motion:boolean}) {
  const {t,locale}=useI18n();
  const master=topology?.regions.find(r=>r.role==='master')?.id;
  const slaves=topology?.regions.filter(r=>r.role==='slave')??[];
  const active=run?.state==='running'&&run.settings.scenario==='replication';
  const ack=active?run.write_ack:undefined;
  const delivered=active?run.replication_results?.reduce((sum,r)=>sum+r.delivered,0):undefined;
  return <section className="replication-direct-path" aria-label={t('Measured gRPC replication path','Измеряемый путь репликации gRPC')}>
    <div><Monitor size={15} aria-hidden="true"/><strong>{t('Generator','Генератор')}</strong><small>gRPC</small></div>
    <div className="direct-replication-edge" data-observed={!!ack?.success}><span>{t('Put / ACK','Put / ACK')}</span><div><i/>{active&&motion&&!!ack?.success&&<span className="benchmark-packet-track"><i className="benchmark-packet"/></span>}<ArrowRight size={15} aria-hidden="true"/></div><small>{ack?ack.success.toLocaleString(locale)+' '+t('ACK','ACK'):'—'}</small></div>
    <div><Layers3 size={15} aria-hidden="true"/><strong>{master??t('Master','Master')}</strong><small>{t('Master Gateway','Gateway master')}</small></div>
    <div className="direct-replication-edge" data-observed={!!delivered}><span>{t('Async replication','Асинхронная репликация')}</span><div><i/>{active&&motion&&!!delivered&&<span className="benchmark-packet-track"><i className="benchmark-packet"/></span>}<ArrowRight size={15} aria-hidden="true"/></div><small>{delivered===undefined?'—':delivered.toLocaleString(locale)+' '+t('verified','проверено')}</small></div>
    <div><GitBranch size={16} aria-hidden="true"/><strong>{slaves.length?slaves.map(r=>r.id).join(', '):t('Slave regions','Регионы slave')}</strong><small>{t('Generator verifies using local GET','Генератор проверяет локальным GET')}</small></div>
  </section>;
}

/** Each observed write is an ordinal in a bounded trace; the grid shows status and actual latency. */
export function ReplicationTrace({run}:{run:Run}) {
  const {t,locale}=useI18n();
  const observations=run.write_observations??[];
  const [picked,setPicked]=useState<number>();
  const requested=Math.max(1,Math.min(100,run.settings.requests));
  const live=run.state==='running';
  const columns=Array.from({length:requested},(_,i)=>i+1);
  const observed=new Map(observations.map(write=>[write.number,write]));
  const targets=run.topology?.regions.filter(region=>region.role==='slave').map(region=>region.id)??[...new Set(observations.flatMap(write=>write.deliveries.map(d=>d.region)))];
  const rows=[{id:'master-ack',region:undefined,label:t('Master ACK','ACK master')},...targets.map(region=>({id:region,region,label:region}))];
  const current=Math.max(1,Math.min(picked??observations.at(-1)?.number??1,requested));
  const ceiling=axisLimit(Math.max(0,...observations.flatMap(write=>[write.ack_ms??0,...write.deliveries.map(d=>d.observed_ms??0)])));
  const num=(n:number)=>n.toLocaleString(locale,{maximumFractionDigits:2,minimumFractionDigits:2});
  const reading=(cell:Cell)=>cell.ms===undefined?stateName(cell.state,t):`${num(cell.ms)} ${t('ms','мс')}`;
  return <section className="replication-trace" aria-label={t('Individual write trace','Ход отдельных записей')}>
    <header className="trace-header"><div><h3><GitBranch size={17} aria-hidden="true"/>{t('Individual write trace','Ход отдельных записей')}</h3><p>{t('Master confirmation and observed local delivery for each write.','Подтверждение master и наблюдаемая локальная доставка каждой записи.')}</p></div><strong>{observations.length} / {requested}</strong></header>
    <div className="trace-legend"><span><Check size={12}/>{t('Confirmed','Подтверждено')}</span><span><X size={12}/>{t('Mismatch / ACK error','Расхождение / ошибка ACK')}</span><span><Clock3 size={12}/>{t('Timeout','Таймаут')}</span><span>○ / — {t('Pending / unverified','Ожидание / не проверено')}</span></div>
    <div className="trace-scroll" tabIndex={0} role="region" aria-label={t('Scrollable write grid','Прокручиваемая сетка записей')}>
      <div className="trace-matrix" style={{minWidth:`${125+requested*22}px`}}>
        <div className="trace-row"><span className="trace-label">{t('Write','Запись')}</span><div className="trace-cells" style={{gridTemplateColumns:`repeat(${requested},minmax(20px,1fr))`}}>
          {columns.map(n=><button type="button" className="trace-index" key={n} aria-label={`${t('Inspect write','Просмотреть запись')} ${n}`} aria-pressed={n===current} tabIndex={n===current?0:-1}
            onClick={()=>setPicked(n)} onKeyDown={event=>{if(event.key==='ArrowRight'||event.key==='ArrowLeft'){event.preventDefault();const next=Math.max(1,Math.min(requested,n+(event.key==='ArrowRight'?1:-1)));setPicked(next);(event.currentTarget.parentElement?.children[next-1] as HTMLElement|undefined)?.focus();}}}>{requested<=20||n===1||n%10===0||n===current?n:'·'}</button>)}
        </div></div>
        {rows.map(row=><div key={row.id} className="trace-row"><span className="trace-label">{row.label}</span><div className="trace-cells" style={{gridTemplateColumns:`repeat(${requested},minmax(20px,1fr))`}}>
          {columns.map(n=>{
            let cell=traceCell(observed.get(n),row.region);
            if(!live&&!observed.has(n))cell={state:'not_attempted'};
            const title=`${row.label} · #${n} · ${stateName(cell.state,t)}${cell.ms===undefined?'':` · ${num(cell.ms)} ${t('ms','мс')}`}`;
            return <span key={n} className="trace-cell" data-state={cell.state} data-selected={current===n} title={title} aria-label={title}>
              {cell.ms!==undefined&&<i aria-hidden="true" style={{transform:`scaleY(${Math.min(1,Math.max(0,cell.ms/ceiling))})`}}/>}
              <b aria-hidden="true">{cell.state==='delivered'?'✓':cell.state==='mismatch'||cell.state==='ack_failed'?'×':cell.state==='timeout'?'!':cell.state==='pending'?'○':'—'}</b>
            </span>;
          })}
        </div></div>)}
      </div>
    </div>
    <div className="trace-controls"><label>{t('Inspect write','Просмотр записи')} <strong>#{current}</strong><input type="range" min={1} max={requested} step={1} value={current} disabled={requested===1} onChange={event=>setPicked(event.target.valueAsNumber)}/></label>
      {picked!==undefined&&<button type="button" className="bare" onClick={()=>setPicked(undefined)}><RotateCcw size={14} aria-hidden="true"/>{t('Latest write','Последняя запись')}</button>}</div>
    <div className="trace-readout">{rows.map(row=>{
      let cell=traceCell(observed.get(current),row.region);
      if(!live&&!observed.has(current))cell={state:'not_attempted'};
      return <div key={row.id} data-state={cell.state}><span>{row.label}</span><strong>{reading(cell)}</strong><small>{cell.ms!==undefined&&stateName(cell.state,t)}</small></div>;
    })}</div>
    <p className="timeline-note">{t('Cell bars share a 0–','Высота полосок на общей шкале 0–')}{ceiling.toLocaleString(locale)} {t('ms scale. ACK and slave observation measure different parts of the write path. An unconfirmed write is not treated as delivered.','мс. ACK и наблюдение slave измеряют разные части пути записи. Неподтверждённая запись не считается доставленной.')}</p>
  </section>;
}
