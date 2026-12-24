import { useState } from 'react';
import { Link } from 'react-router';
import { ArrowRight, Check, Clock3, GitBranch, Layers3, Monitor, RotateCcw, X } from 'lucide-react';
import type { Run } from './benchmark';
import type { BenchmarkTopology } from './benchmark-topology';
import { axisLimit } from './benchmark-chart-utils';
import { useI18n, type Translate } from './i18n';

type DeliveryState='not_attempted'|'delivered'|'mismatch'|'timeout'|'cancelled';
interface DeliveryObservation { readonly region:string; readonly state:DeliveryState; readonly observed_ms?:number; readonly instance?:string; readonly revision?:string; readonly probe_attempts?:number; readonly reason?:string }
export interface WriteObservation {readonly number:number;readonly partition_id?:number;readonly ack_instance?:string;readonly ack_revision?:string;readonly ack_error?:string;readonly ack_ms?:number;readonly ack_ok:boolean;readonly deliveries:readonly DeliveryObservation[]}
export interface ReplicationPlan {readonly protocol:string;readonly shard_strategy:string;readonly connect_ms?:number;readonly poll_interval_ms:number;readonly slave_deadline_ms:number}
type CellState=DeliveryState|'ack_failed'|'pending';
type Cell = {readonly state:CellState;readonly ms?:number};
const stateName=(state:CellState,t:Translate)=> ({
  delivered:t('Confirmed','Подтверждено'),mismatch:t('Mismatch','Расхождение'),timeout:t('Timeout','Таймаут'),
  not_attempted:t('Not attempted','Не проверялось'),ack_failed:t('ACK failed','Ошибка ACK'),pending:t('Pending','Ожидает'),cancelled:t('Cancelled','Прервано')
})[state];
export function traceCell(write:WriteObservation|undefined,region?:string):Cell {
  if(!write)return {state:'pending'};
  if(!region)return write.ack_ok?{state:'delivered',ms:write.ack_ms}:{state:write.ack_error==='cancelled'?'cancelled':'ack_failed'};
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

type Coverage={shard:number;planned:number;attempted:number;confirmed:number;latest?:number};
export function shardCoverage(run:Run):Coverage[] {
  const count=run.topology?.partition_count??0;
  if(run.replication_plan?.shard_strategy!=='fixed_round_robin'||!Number.isInteger(count)||count<1||count>128)return [];
  const writes=run.write_observations??[];
  const required=new Set(run.topology?.regions.filter(r=>r.role==='slave').map(r=>r.id)??[]);
  return Array.from({length:count},(_,shard)=>{
    const entries=writes.filter(w=>w.partition_id===shard);
    const confirmed=entries.reduce((n,w)=>n+Number(w.ack_ok&&required.size>0&&[...required].every(id=>w.deliveries.some(d=>d.region===id&&d.state==='delivered'))),0);
    return {shard,planned:Math.floor(run.settings.requests/count)+(shard<run.settings.requests%count?1:0),attempted:entries.length,confirmed,latest:entries.at(-1)?.number};
  });
}
function ShardCoverage({run,selected,onPick}:{run:Run;selected?:number;onPick:(n:number)=>void}) {
  const {t}=useI18n();
  const coverage=shardCoverage(run);
  if(!coverage.length)return null;
  const tested=coverage.filter(shard=>shard.attempted>0).length;
  const verified=coverage.filter(shard=>shard.confirmed>0).length;
  return <section className="shard-coverage" aria-label={t('Measured shard coverage','Покрытие шардов измерениями')}>
    <header><span><Layers3 size={15} aria-hidden="true"/><b>{t('Shard coverage','Покрытие шардов')}</b></span><small>{tested}/{coverage.length} {t('tested','проверено')} · {verified}/{coverage.length} {t('verified in every slave','подтверждено во всех slave')}</small></header>
    <div>{coverage.map(shard=><button type="button" className="coverage-shard" key={shard.shard} aria-pressed={selected===shard.shard} disabled={shard.latest===undefined}
      aria-label={t('Shard ','Шард ')+shard.shard+': '+shard.confirmed+'/'+shard.attempted+' '+t('fully verified','полностью подтверждено')+'; '+shard.planned+' '+t('planned','в плане')}
      data-tested={shard.attempted>0} onClick={()=>{if(shard.latest!==undefined)onPick(shard.latest);}}>
      <span><b>{t('Shard','Шард')} {shard.shard}</b><small>{shard.attempted}/{shard.planned} {t('attempts','попыток')}</small></span>
      <div className="coverage-track" aria-hidden="true">{shard.planned>0&&<><i style={{transform:`scaleX(${Math.min(1,shard.attempted/shard.planned)})`}}/><em style={{transform:`scaleX(${Math.min(1,shard.confirmed/shard.planned)})`}}/></>}</div>
      <small>{shard.confirmed} {t('fully verified','полностью подтверждено')}</small>
    </button>)}</div>
    <p>{t('Keys target fixed shards in turn; choose a measured shard to inspect its latest write.','Ключи по очереди распределяются по фиксированным шардам. Выберите измеренный шард, чтобы увидеть его последнюю запись.')}</p>
  </section>;
}
const errorReason=(reason:string|undefined,t:Translate)=>({
  route:t('Unexpected serving region or node','Неожиданный регион или узел'),
  revision:t('Revision mismatch','Расхождение версии'),
  payload:t('Payload mismatch','Расхождение значения'),
  rpc:t('RPC error','Ошибка RPC'),
  status:t('Write rejected','Запись отклонена'),
  cancelled:t('Run stopped','Прогон остановлен'),
  deadline:t('Verification deadline expired','Истекло время проверки')
} as Record<string,string>)[reason??''];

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
    <ShardCoverage run={run} selected={observed.get(current)?.partition_id} onPick={setPicked}/>
    <div className="trace-legend"><span><Check size={12}/>{t('Confirmed','Подтверждено')}</span><span><X size={12}/>{t('Mismatch / ACK error','Расхождение / ошибка ACK')}</span><span><Clock3 size={12}/>{t('Timeout','Таймаут')}</span><span>○ / — {t('Pending / unverified','Ожидание / не проверено')}</span><span>■ {t('Cancelled','Прервано')}</span></div>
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
              <b aria-hidden="true">{cell.state==='delivered'?'✓':cell.state==='mismatch'||cell.state==='ack_failed'?'×':cell.state==='timeout'?'!':cell.state==='cancelled'?'■':cell.state==='pending'?'○':'—'}</b>
            </span>;
          })}
        </div></div>)}
      </div>
    </div>
    <div className="trace-controls"><label>{t('Inspect write','Просмотр записи')} <strong>#{current}</strong><input type="range" min={1} max={requested} step={1} value={current} disabled={requested===1} onChange={event=>setPicked(event.target.valueAsNumber)}/></label>
      {picked!==undefined&&<button type="button" className="bare" onClick={()=>setPicked(undefined)}><RotateCcw size={14} aria-hidden="true"/>{t('Latest write','Последняя запись')}</button>}</div>
    <div className="trace-evidence-head"><b>#{current}{observed.get(current)?.partition_id!==undefined&&` · ${t('Shard','Шард')} ${observed.get(current)?.partition_id}`}</b><small>{t('Observed serving nodes','Фактические обслужившие узлы')}</small></div>
    <div className="trace-readout">{rows.map(row=>{
      const write=observed.get(current);
      const delivery=write?.deliveries.find(d=>d.region===row.region);
      let cell=traceCell(write,row.region);
      if(!live&&!observed.has(current))cell={state:'not_attempted'};
      const instance=row.region?delivery?.instance:write?.ack_instance;
      const instanceRegion=row.region??run.topology?.regions.find(r=>r.role==='master')?.id;
      const inspect=instance&&instanceRegion?write?.partition_id!==undefined
        ?'/nodes?'+new URLSearchParams({region:instanceRegion,partition:String(write.partition_id),q:instance})
        :'/topology?'+new URLSearchParams({region:instanceRegion,node:instance}):undefined;
      const revision=row.region?delivery?.revision:write?.ack_revision;
      const reason=errorReason(row.region?delivery?.reason:write?.ack_error,t);
      return <div key={row.id} data-state={cell.state}><span>{row.label}</span><strong>{reading(cell)}</strong><small>{cell.ms!==undefined&&stateName(cell.state,t)}</small>
        {(instance||revision||delivery?.probe_attempts!==undefined||reason)&&<dl className="trace-node-evidence">
          {instance&&<><dt>Storage Node</dt><dd>{inspect?<Link to={inspect} aria-label={t('Inspect storage node ','Открыть узел ')+instance}><code>{instance}</code></Link>:<code>{instance}</code>}</dd></>}
          {revision!==undefined&&<><dt>{t('Revision','Версия')}</dt><dd>{revision}</dd></>}
          {delivery?.probe_attempts!==undefined&&<><dt>{t('Local GET probes','Локальных GET')}</dt><dd>{delivery.probe_attempts}</dd></>}
          {reason&&<><dt>{t('Reason','Причина')}</dt><dd>{reason}</dd></>}
        </dl>}
      </div>;
    })}</div>
    <p className="timeline-note">{t('Cell bars share a 0–','Высота полосок на общей шкале 0–')}{ceiling.toLocaleString(locale)} {t('ms scale. ACK and slave observation measure different parts of the write path. An unconfirmed write is not treated as delivered.','мс. ACK и наблюдение slave измеряют разные части пути записи. Неподтверждённая запись не считается доставленной.')}{run.replication_plan&&' '+t('Delivery includes polling and the local GET response.','Доставка включает интервалы опроса и локальный ответ GET.')}</p>
  </section>;
}
