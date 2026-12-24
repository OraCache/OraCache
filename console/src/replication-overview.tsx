import { useState } from 'react';
import { ArrowRight, Clock3, Database, GitBranch, Layers3, Search } from 'lucide-react';
import { Link } from 'react-router';
import type { Config, Metric, Snapshot } from './api';
import type { Run } from './benchmark';
import { axisLimit } from './benchmark-chart-utils';
import { pageWindow, PaginationBar } from './cluster-navigation';
import { useI18n, type Translate } from './i18n';
import { Badge, Empty, GrafanaLink, Panel, Problem, Table } from './ui';
import './replication-overview.css';

type QueueState = 'measured' | 'partial' | 'unobserved';
interface QueueObservation { source:string; target:string; partition:number; sourceLeader?:string; targetLeader?:string; reportedTargetLeader?:string; targetReadable?:boolean; pending?:number; limit?:number; pendingAt?:number; limitAt?:number; state:QueueState; }
function counter(metric:Metric|undefined):number|undefined {
  const value=metric?.value[1];
  if(value===undefined||value.trim()==='')return undefined;
  const n=Number(value);
  return Number.isSafeInteger(n)&&n>=0?n:undefined;
}
function sampleKey(name:string,source:string,target:string,partition:string,leader:string):string {return JSON.stringify([name,source,target,partition,leader]);}
function indexSamples(metrics:readonly Metric[]) {
  const indexed=new Map<string,Metric|null>();
  for(const sample of metrics){
    const {console_metric:name,region:source,target_region:target,partition,node_id:leader}=sample.metric;
    if(!name||!source||!target||!partition||!leader)continue;
    const key=sampleKey(name,source,target,partition,leader);
    const prior=indexed.get(key);
    if(prior===undefined)indexed.set(key,sample);
    else if(prior===null||prior.value[1]!==sample.value[1]||prior.value[0]!==sample.value[0])indexed.set(key,null);
  }
  return indexed;
}
export function queueObservations(snapshot?:Snapshot):QueueObservation[] {
  if(snapshot?.monitoring!=='connected')return [];
  const metrics=snapshot.metrics??[];
  const indexed=indexSamples(metrics);
  const links=new Map<string,{source:string;target:string;partition:number;label:string}>();
  for(const sample of metrics){
    if(sample.metric.console_metric!=='oracache_replication_outbox_limit'&&sample.metric.console_metric!=='oracache_replication_outbox_pending')continue;
    const {region:source,target_region:target,partition:label}=sample.metric;
    if(!source||!target||!label||!/^\d+$/.test(label)||!Number.isSafeInteger(Number(label)))continue;
    const partition=Number(label);
    links.set(JSON.stringify([source,target,partition]),{source,target,partition,label});
  }
  return [...links.values()].map(({source,target,partition,label})=>{
    const group=snapshot.config?.partitions?.find(g=>g.region===source&&(g.partition_id??0)===partition);
    const destination=snapshot.config?.partitions?.find(g=>g.region===target&&(g.partition_id??0)===partition);
    const sourceLeader=snapshot.control==='connected'&&group?.readable?group.leader_node_id:undefined;
    const targetLeader=snapshot.control==='connected'&&destination?.readable?destination.leader_node_id:undefined;
    const pendingSample=sourceLeader?indexed.get(sampleKey('oracache_replication_outbox_pending',source,target,label,sourceLeader))??undefined:undefined;
    const limitSample=sourceLeader?indexed.get(sampleKey('oracache_replication_outbox_limit',source,target,label,sourceLeader))??undefined:undefined;
    const pending=counter(pendingSample),limit=counter(limitSample);
    const complete=pending!==undefined&&limit!==undefined&&pendingSample?.value[0]===limitSample?.value[0];
    return {source,target,partition,sourceLeader,targetLeader,reportedTargetLeader:destination?.leader_node_id,targetReadable:snapshot.control==='connected'?destination?.readable:undefined,pending,limit,
      pendingAt:pending!==undefined?pendingSample?.value[0]:undefined,limitAt:limit!==undefined?limitSample?.value[0]:undefined,
      state:complete?'measured':pending!==undefined||limit!==undefined?'partial':'unobserved'};
  });
}
function occupancy(row:QueueObservation):number|undefined {return row.state==='measured'&&row.pending!==undefined&&row.limit!==undefined&&row.limit>0?row.pending/row.limit:undefined;}
const stateName=(state:QueueState,t:Translate)=>state==='measured'?t('Measured','Измерено'):state==='partial'?t('Partial sample','Неполный замер'):t('Unconfirmed','Не подтверждено');
const time=(at:number|undefined,locale:string)=>at!==undefined&&Number.isFinite(at)?new Date(at*1000).toLocaleTimeString(locale,{hour:'2-digit',minute:'2-digit',second:'2-digit'}):'—';
const routeURL=(region:string,partition:number)=>`/shards?${new URLSearchParams({region,partition:String(partition)})}`;
export function OutboxOverview({snapshot,config}:{snapshot?:Snapshot;config?:Config}) {
  const {t,locale}=useI18n();
  const [query,setQuery]=useState('');
  const [target,setTarget]=useState('');
  const [state,setState]=useState('');
  const [page,setPage]=useState(1);
  const [size,setSize]=useState(20);
  const [sort,setSort]=useState('occupancy');
  const rows=queueObservations(snapshot);
  const measured=rows.filter(row=>row.state==='measured');
  const consistent=measured.filter(row=>occupancy(row)!==undefined);
  const targets=[...new Set(rows.map(row=>row.target))].sort();
  const terms=query.trim().toLowerCase().split(/\s+/).filter(Boolean);
  const match=rows.filter(row=>(!target||row.target===target)&&(!state||(state==='saturated'?(occupancy(row)??-1)>=.8:row.state===state))&&terms.every(term=>[row.source,row.target,`P${row.partition}`,String(row.partition),row.sourceLeader,row.targetLeader,row.reportedTargetLeader].join(' ').toLowerCase().includes(term)));
  const comparePath=(a:QueueObservation,b:QueueObservation)=>a.source.localeCompare(b.source)||a.target.localeCompare(b.target)||a.partition-b.partition;
  match.sort(sort==='path'?comparePath:(a,b)=>(occupancy(b)??-1)-(occupancy(a)??-1)||comparePath(a,b));
  const window=pageWindow(match,page,size);
  const n=(v:number|undefined,d=0)=>v===undefined?'—':v.toLocaleString(locale,{maximumFractionDigits:d});
  return <Panel className="outbox-overview spaced" title={t('Continuous outbox monitoring','Непрерывное наблюдение outbox')} icon={<Database size={17}/>} action={<Badge label={snapshot?.monitoring??'Connecting'}/> }>
    {!rows.length?<Empty>{t('No replication series available.','Пока нет метрик репликации.')}</Empty>:<>
      <div className="outbox-summary"><div><small>{t('Discovered paths','Найдено направлений')}</small><b>{rows.length}</b><span>{t('region × partition','регион × партиция')}</span></div><div><small>{t('Leader counters','Счётчики лидеров')}</small><b>{measured.length}/{rows.length}</b><span>{t('complete samples','полных замеров')}</span></div><div><small>{t('Observed queued events','Наблюдаемые события в очередях')}</small><b>{measured.length?n(measured.reduce((sum,row)=>sum+(row.pending??0),0)):'—'}</b><span>{t('sum of complete samples only','сумма только полных замеров')}</span></div><div><small>{t('Occupancy ≥ 80%','Заполнение ≥ 80%')}</small><b>{consistent.length?`${consistent.filter(row=>occupancy(row)!>=.8).length}/${consistent.length}`:'—'}</b><span>{t('valid limits only','только при валидном лимите')}</span></div></div>
      <div className="outbox-filters"><label><Search size={15} aria-hidden="true"/>{t('Find a path','Найти направление')}<input value={query} onChange={event=>{setQuery(event.target.value);setPage(1);}} placeholder={t('Region, shard, node','Регион, шард, узел')}/></label>
        <label>{t('Destination','Назначение')}<select value={target} onChange={event=>{setTarget(event.target.value);setPage(1);}}><option value="">{t('All regions','Все регионы')}</option>{targets.map(id=><option key={id}>{id}</option>)}</select></label>
        <label>{t('Observation','Наблюдение')}<select value={state} onChange={event=>{setState(event.target.value);setPage(1);}}><option value="">{t('All states','Все состояния')}</option>{(['measured','partial','unobserved'] as const).map(s=><option key={s} value={s}>{stateName(s,t)}</option>)}<option value="saturated">{t('Occupancy ≥ 80%','Заполнение ≥ 80%')}</option></select></label>
        <label>{t('Sort by','Сортировка')}<select value={sort} onChange={event=>{setSort(event.target.value);setPage(1);}}><option value="occupancy">{t('Highest occupancy','По заполнению')}</option><option value="path">{t('Region / shard','Регион / шард')}</option></select></label>
      </div>
      {match.length?<><Table heads={[t('Direction / shard','Направление / шард'),t('Source leader','Лидер источника'),t('Destination leader','Лидер назначения'),t('Pending / limit','Очередь / лимит'),t('Observation','Наблюдение'),t('Query time','Время запроса'),t('Metrics','Метрики')]}>
        {window.items.map(row=>{const fill=occupancy(row);return <tr key={JSON.stringify([row.source,row.target,row.partition])}>
          <th scope="row"><Link to={routeURL(row.source,row.partition)}>{row.source} → {row.target}</Link><small>P{row.partition}</small></th>
          <td>{row.sourceLeader?<Link to={routeURL(row.source,row.partition)} className="mono">{row.sourceLeader}</Link>:'—'}</td>
          <td>{row.targetLeader?<Link to={routeURL(row.target,row.partition)} className="mono">{row.targetLeader}</Link>:row.reportedTargetLeader?<><span className="mono">{row.reportedTargetLeader}</span><small>{t('Last reported','Последний известный')}</small></>:'—'}<small>{row.targetReadable===undefined?t('Unconfirmed','Не подтверждено'):row.targetReadable?t('Readable','Доступен для чтения'):t('Unavailable','Недоступен')}</small></td>
          <td><div className="outbox-occupancy"><b>{n(row.pending)} / {n(row.limit)}</b>{fill===undefined?<small>{t('Occupancy unavailable','Заполнение неизвестно')}</small>:<><div className="outbox-fill" data-high={fill>=.8} aria-hidden="true"><i style={{transform:`scaleX(${Math.min(1,fill)})`}}/></div><small>{n(fill*100,1)}%</small></>}</div></td>
          <td><Badge label={stateName(row.state,t)} tone={row.state==='measured'?'neutral':'warn'}/></td>
          <td className="mono">{row.pendingAt===row.limitAt?time(row.pendingAt,locale):`${time(row.pendingAt,locale)} / ${time(row.limitAt,locale)}`}</td>
          <td><GrafanaLink config={config} region={row.source} partition={row.partition} node={row.sourceLeader} label={t('Open metrics','Открыть метрики')}/></td>
        </tr>;})}
      </Table><PaginationBar total={match.length} page={window.page} pages={window.pages} first={window.first} last={window.last} size={size} onPage={setPage} onSize={n=>{setSize(n);setPage(1);}} label={t('Outbox pagination','Страницы outbox')}/></>:<Empty>{t('No paths match these filters.','Нет направлений по выбранным фильтрам.')}</Empty>}
    </>}
    <div className="panel-note">{t('Prometheus instant query; counters are selected only from the confirmed source leader, target and shard. Missing / conflicting samples are not zero. Query time is evaluation time, not the original scrape time.','Мгновенный запрос Prometheus: счётчики только подтверждённого лидера, цели и шарда. Отсутствующие / конфликтующие замеры не равны нулю. Время запроса — время вычисления, не исходного сбора.')}</div>
  </Panel>;
}

export const latestReplicationRun=(history:readonly Run[]|undefined)=>history?.find(run=>run.settings.scenario==='replication'&&run.state!=='idle'&&run.state!=='running');
export function ReplicationProbeOverview({run,loading,error,regionCount}:{run?:Run;loading:boolean;error?:string;regionCount?:number}) {
  const {t,locale}=useI18n();
  const results=run?.replication_results??[];
  const ack=run?.write_ack;
  const ms=(v:number|undefined)=>v===undefined?'—':v.toLocaleString(locale,{maximumFractionDigits:2});
  const deliveries=results.reduce((n,r)=>n+r.delivered,0);
  const attempted=results.reduce((n,r)=>n+r.attempted,0);
  const maximum=axisLimit(Math.max(0,...results.filter(r=>r.delivered>0).map(r=>r.p95_ms)));
  const master=run?.topology?.regions.find(r=>r.role==='master')?.id??'Master';
  const date=new Date(run?.finished_at??run?.started_at??'');
  const stamp=Number.isNaN(date.getTime())?'—':date.toLocaleString(locale);
  const archive=run?.id&&/^[a-f0-9]{32}$/.test(run.id)?`/benchmark?${new URLSearchParams({scenario:'replication',archive:run.id})}`:undefined;
  return <Panel className="replication-probe-overview spaced" title={t('Last recorded delivery probe','Последняя проверка доставки')} icon={<GitBranch size={18}/>} action={<Link className="button subtle" to="/benchmark?scenario=replication">{t('Run a probe','Проверить репликацию')}<ArrowRight size={15} aria-hidden="true"/></Link>}>
    {error&&<Problem>{t('Journal unavailable:','Журнал недоступен:')} {error}</Problem>}
    {!run?<div className="probe-empty"><GitBranch size={28} aria-hidden="true"/><div><b>{loading?t('Loading recorded probes…','Загрузка измерений…'):t('No recorded replication probe','Проверок репликации ещё нет')}</b><p>{regionCount!==undefined&&regionCount<2?t('Configure a topology with at least two regions before measuring delivery.','Для замера доставки нужен стенд минимум с двумя регионами.'):t('Run the write scenario to measure real master ACK and local verification in slave regions.','Запустите сценарий записи: он измерит реальный ACK master и локальную проверку в slave-регионах.')}</p></div></div>:<>
      <div className="probe-record-header"><div><Clock3 size={15} aria-hidden="true"/><b>#{run.id?.slice(0,8)??'—'}</b><span>{stamp} · {t('recorded result, not live monitoring','сохранённый результат, не текущий мониторинг')}</span></div><Badge label={run.state} tone={run.state==='error'||results.some(r=>r.mismatches>0)?'bad':run.state==='cancelled'||results.some(r=>r.timeouts>0||!!r.cancelled)||(ack?.errors??0)>0?'warn':'neutral'}/></div>
      <div className="probe-stats"><div><small>{t('Master writes confirmed','Записей подтверждено master')}</small><b>{ack?`${ack.success}/${ack.attempted}`:'—'}</b><span>{t('ACK p95','ACK p95')}: {ms(ack?.success?ack.p95_ms:undefined)} {t('ms','мс')}{ack&&` · ${ack.errors} ${t('errors','ош.')}`}</span></div><div><small>{t('Deliveries verified','Подтверждённая доставка')}</small><b>{results.length?`${deliveries}/${attempted}`:'—'}</b><span>{results.length?`${results.length} ${t('slave regions','slave-регионов')}`:t('No delivery samples','Нет замеров доставки')}</span></div><div><small>{t('Recorded topology','Топология замера')}</small><b>{run.topology?`${run.topology.regions.length} × ${run.topology.partition_count}`:'—'}</b><span>{t('regions × partitions','регионов × партиций')}</span></div></div>
      {results.length>0&&<div className="probe-chart"><header><h3>{t('Observed local delivery','Наблюдаемая локальная доставка')}</h3><span>{t('From master ACK to local verification','От ACK master до локальной проверки')} · {t('ms','мс')}</span></header>
        <div className="probe-chart-legend"><span><i className="probe-p50"/>p50</span><span><i className="probe-p95"/>p95</span><span>{t('RTT is configured separately','RTT задана отдельно')}</span></div>
        {results.map(r=><div className="probe-row" key={r.region} data-target={r.region}>
          <div className="probe-row-label"><strong>{master} <ArrowRight size={13} aria-hidden="true"/> {r.region}</strong><small>{t('Added RTT','Добавленная RTT')}: {ms(run.settings.network?.replication_rtt_ms?.[r.region])} {t('ms','мс')}</small></div>
          <div className="probe-bar-stack"><div className="probe-bar"><span>p50</span><div><i className="probe-p50" style={{width:`${r.delivered?Math.min(100,r.p50_ms/maximum*100):0}%`}}/></div><b>{ms(r.delivered?r.p50_ms:undefined)}</b></div><div className="probe-bar"><span>p95</span><div><i className="probe-p95" style={{width:`${r.delivered?Math.min(100,r.p95_ms/maximum*100):0}%`}}/></div><b>{ms(r.delivered?r.p95_ms:undefined)}</b></div></div>
          <div className="probe-delivery-state"><b>{r.delivered}/{r.attempted} {t('verified','проверено')}</b><small>{t('Mismatch / timeout / cancelled','Расх. / таймаут / прервано')}: {r.mismatches} / {r.timeouts} / {r.cancelled??0}</small></div>
        </div>)}
        <div className="probe-axis-row"><div className="probe-axis"><span>0</span><span>{ms(maximum/2)}</span><span>{ms(maximum)} {t('ms','мс')}</span></div></div>
        {results.some(r=>r.delivered>0&&r.delivered<100)&&<p className="probe-small-sample">{t('Percentiles are empirical over the recorded samples; a small sample does not establish a stable tail distribution.','Перцентили рассчитаны по имеющимся измерениям; малая выборка не определяет устойчивый хвост распределения.')}</p>}
      </div>}
      {run.error&&<Problem>{run.error}</Problem>}
      <div className="probe-actions">{archive&&<Link className="button" to={archive}><Layers3 size={15} aria-hidden="true"/>{t('Open individual write evidence','Открыть детали каждой записи')}<ArrowRight size={15} aria-hidden="true"/></Link>}<span>{t('Latest terminal probe in the current generator session; measurements remain unchanged until another run.','Последний завершённый прогон текущего нагрузчика; замеры не меняются до следующего прогона.')}</span></div>
    </>}
  </Panel>;
}
