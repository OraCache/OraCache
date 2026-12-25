import {expectedOffers,isTimed,isMaximum} from './benchmark-duration';
import {PulseDashboard} from './benchmark-pulse';
import {StressResults} from './benchmark-stress';
import {NetworkObservations} from './benchmark-network-observations';
import {ComparisonChart,ComparisonConditions} from './benchmark-comparison-chart';
import { TopologyObservation } from './benchmark-topology-observation';
import { RawRunDownload } from './benchmark-export-controls';
import { completeEvidence, experimentScenario, sameRequestPlan, safeRevision } from './benchmark-repeatability';
import { comparableRuns, comparisonDelta, comparisonRows } from './benchmark-comparison';
import { RepeatabilityPanel } from './benchmark-repeatability-panel';
export { sameRequestPlan } from './benchmark-repeatability';
import { LatencyDistributionPanel } from './benchmark-distribution';
import { useEffect, useId, useRef, useState } from 'react';
import { CalendarClock, ChevronRight, History, Layers3, RotateCcw, X } from 'lucide-react';
import { useSearchParams } from 'react-router';
import { useQuery } from './api';
import type { Result, Run } from './benchmark';
import type { Metric } from './benchmark-plot';
import { BenchmarkResults } from './benchmark-results';
import { RecordSetDownloads, ReportButton } from './benchmark-report';
import { PhaseTimeline } from './benchmark-timeline';
import { ReplicationTrace } from './benchmark-replication-trace';
import { patternName, WorkloadPlanSummary } from './benchmark-workload';
import { PGWorkPanel } from './benchmark-pgwork';
import { problemText, useI18n, type Translate } from './i18n';
import { Badge, Empty, Problem, Table } from './ui';

const scenario=experimentScenario;
const experimentName=(r:Run,t:Translate)=>scenario(r)==='stress'?t('Native gRPC stress','Нагрузка gRPC'):scenario(r)==='replication'?t('Write & replicate','Записи и репликация'):r.settings.view==='basic'?t('Basic profile','Базовый профиль'):t('Profile overview','Расширенный профиль');
const num=(locale:string,n:number,digits=2)=>n.toLocaleString(locale,{maximumFractionDigits:digits,minimumFractionDigits:0});
function dateLabel(run:Run,locale:string):string {
  const date=new Date(run.started_at??'');
  return Number.isNaN(date.getTime())?'—':new Intl.DateTimeFormat(locale,{month:'short',day:'numeric',hour:'2-digit',minute:'2-digit',second:'2-digit'}).format(date);
}
const shortID=(r:Run)=>r.id?.slice(0,8)??'—';
const findPhase=(r:Run,m:Result['mode'])=>r.results?.find(item=>item.mode===m);
const latency=(r:Run,m:Result['mode'])=>{const p=findPhase(r,m);return p?.success?p.p95_ms:undefined;};
const statusTone=(r:Run)=>r.state==='error'?'bad':r.state==='done'&&scenario(r)==='stress'?'neutral':r.state==='done'&&completeEvidence(r)?'good':'warn';
function networkCaption(run:Run,t:Translate):string {
  if(scenario(run)==='stress')return t('Direct regional gRPC','Прямой региональный gRPC');
  const net=run.settings.network;
  if(!net)return 'RTT —';
  const unit=t('ms','мс');
  return scenario(run)==='read'?`RTT ${net.client_rtt_ms}/${net.cache_rtt_ms}/${net.db_rtt_ms} ${unit}`:
    Object.keys(net.replication_rtt_ms??{}).length?Object.entries(net.replication_rtt_ms??{}).map(([id,value])=>`${id} +${value} ${unit}`).join(' · '):t('Replication RTT not recorded','RTT репликации не записана');
}


function RunFacts({run,slot}:{run:Run;slot:"A"|"B"}) {
  const {t,locale}=useI18n();
  const settings=run.settings;
  const native=scenario(run)==='stress';
  const timed=scenario(run)==='read'&&isTimed(settings),maximum=timed&&isMaximum(settings);
  const stress=settings.stress;
  const network=settings.network;
  const topology=run.topology;
  const regional=topology?.regions??[];
  const stamp=run.finished_at?new Date(run.finished_at):undefined;
  const finished=stamp&&!Number.isNaN(stamp.getTime())?new Intl.DateTimeFormat(locale,{hour:'2-digit',minute:'2-digit',second:'2-digit'}).format(stamp):'—';
  return <section className="archive-facts" data-slot={slot} data-run-id={run.id} aria-label={t('Recorded run settings','Зафиксированные настройки прогона')}>
    <header><div><h3><span className="archive-slot" data-slot={slot}>{slot}</span>{experimentName(run,t)}</h3><span><CalendarClock size={13} aria-hidden="true"/>{dateLabel(run,locale)} · #{shortID(run)}</span></div><Badge label={run.state} tone={statusTone(run)}/></header>
    <div className="archive-facts-strip">
      <span><small>{native?t('Duration','Длительность'):timed?t('Duration / stage','Длительность этапа'):scenario(run)==='read'?t('Requests / phase','Запросов за этап'):t('Writes','Записей')}</small><b>{native?stress?stress.duration_sec+' '+t('s','с'):'—':timed?settings.pulse!.duration_sec+' '+t('s','с'):settings.requests}{scenario(run)==='read'?' × 3':''}</b></span>
      <span><small>{t('Rate','Нагрузка')}</small><b>{native?stress?`GET ${stress.saturate_read?t('Max','Макс.'):stress.read_rps} / PUT ${stress.saturate_write?t('Max','Макс.'):stress.write_rps}`:'—':scenario(run)==='replication'?t('Sequential','Последовательно'):maximum?t('Maximum','Максимум')+' · '+[settings.pulse?.saturate_read?'GET':null,settings.pulse?.saturate_write?'PUT':null].filter(Boolean).join(' / '):settings.rate_mode==='unlimited'?t('Unlimited','Без лимита'):settings.pulse?`${settings.rps} GET/s · ${settings.pulse.write_rps} PUT/s`:`${settings.rps} RPS`}</b></span>
      <span><small>{t('Topology','Топология')}</small><b>{topology?`${regional.length} × ${topology.partition_count}`:'—'}</b></span>
      <span className="archive-facts-network"><small>{native?t('Transport','Транспорт'):scenario(run)==='read'?t('RTT client/cache/DB','RTT клиент/кэш/БД'):t('Replication RTT','RTT репликации')}</small><b>{networkCaption(run,t)}</b></span>
    </div>
    <details className="archive-full-config"><summary><ChevronRight size={14} aria-hidden="true"/>{t('Full recorded configuration','Полная зафиксированная конфигурация')}</summary>
    <dl><div><dt>{native?t('Scheduled / planned','Наступило по плану / всего'):t('Completed','Завершено')}</dt><dd>{maximum?`${(run.completed/1000).toLocaleString(locale)} / ${(run.total/1000).toLocaleString(locale)} ${t('s offered','с подачи')}`:`${run.completed} / ${run.total}`}</dd></div><div><dt>{t('Finished at','Время окончания')}</dt><dd>{finished}</dd></div>
      {native?<><div><dt>{t('Duration (s)','Длительность (с)')}</dt><dd>{stress?.duration_sec??'—'}</dd></div><div><dt>{t('GET target RPS','Целевой GET RPS')}</dt><dd>{stress?.saturate_read?t('Maximum','Максимум'):stress?.read_rps??'—'}</dd></div><div><dt>{t('PUT target RPS','Целевой PUT RPS')}</dt><dd>{stress?.saturate_write?t('Maximum','Максимум'):stress?.write_rps??'—'}</dd></div><div><dt>{t('GET / PUT concurrency','Параллельность GET / PUT')}</dt><dd>{stress?stress.read_concurrency+' / '+stress.write_concurrency:'—'}</dd></div><div><dt>{t('Read regions requested','Регионы чтения в настройках')}</dt><dd>{stress?.read_regions?.join(', ')||'—'}</dd></div><div><dt>{t('Payload bytes','Размер значения (байт)')}</dt><dd>{stress?.payload_bytes??'—'}</dd></div><div><dt>{t('Write target region','Целевой регион записи')}</dt><dd>{run.stress?.write_region??'—'}</dd></div><div><dt>{t('Read targets in result','Регионы чтения в результате')}</dt><dd>{run.stress?.read_regions?.join(', ')||'—'}</dd></div></>:<div><dt>{scenario(run)==='read'?(timed?t('Recorded request count / stage','Записанное число запросов / этап'):t('Requests / phase','Запросов за этап')):t('Writes','Записей')}</dt><dd>{maximum?'—':settings.requests}</dd></div>}
      {timed&&<><div><dt>{t('Configured offering time / stage','Заданное время подачи / этап')}</dt><dd>{settings.pulse!.duration_sec} {t('s','с')}</dd></div>{!maximum&&<div><dt>{t('Planned offers per stage','Запросов по плану / этап')}</dt><dd>{expectedOffers(settings)?.toLocaleString(locale)??'—'}</dd></div>}</>}
      {scenario(run)==='read'&&<><div><dt>{t('Rate','Нагрузка')}</dt><dd>{maximum?t('Maximum','Максимум')+' · '+[settings.pulse?.saturate_read?'GET':null,settings.pulse?.saturate_write?'PUT':null].filter(Boolean).join(' / '):settings.rate_mode==='unlimited'?t('Unlimited','Без лимита'):settings.pulse?`${settings.rps} GET/s · ${settings.pulse.write_rps} PUT/s`:`${settings.rps} RPS`}</dd></div><div><dt>{t('Concurrent','Параллельных')}</dt><dd>{settings.pulse?.auto_concurrency?t("Auto · up to 256","Авто · до 256"):settings.concurrency}</dd></div><div><dt>Seed</dt><dd>{settings.seed}</dd></div><div><dt>{t('Key access','Доступ к ключам')}</dt><dd>{patternName(settings.access_pattern,t)}</dd></div></>}
      {run.workload_plan&&<><div><dt>{t('Unique / repeated IDs','Уникальные / повторные ID')}</dt><dd>{run.workload_plan.unique_profiles} / {run.workload_plan.repeat_requests}</dd></div><div><dt>{t('Trace fingerprint','Отпечаток последовательности')}</dt><dd><code title={run.workload_plan.trace_sha256}>#{run.workload_plan.trace_sha256.slice(0,10)}</code></dd></div></>}
      {run.replication_plan&&<><div><dt>{t('Probe protocol','Протокол измерения')}</dt><dd>{run.replication_plan.protocol}</dd></div><div><dt>{t('Connection outside timing','Подключение вне замера')}</dt><dd>{run.replication_plan.connect_ms===undefined?'—':num(locale,run.replication_plan.connect_ms)+' '+t('ms','мс')}</dd></div></>}
      {run.deployment&&<><div><dt>{t('Deployment receipt','Развёртывание')}</dt><dd><code title={run.deployment.receipt_id}>#{run.deployment.receipt_id.slice(0,8)}</code></dd></div><div><dt>{t('Build source','Исходники сборки')}</dt><dd><code title={run.deployment.source_revision}>{run.deployment.source_revision.slice(0,8)}{run.deployment.source_dirty?' *':''}</code></dd></div></>}
      {run.database&&<><div><dt>{t('Profile count','Профилей')}</dt><dd>{run.database.profile_count.toLocaleString(locale)}</dd></div><div><dt>{t('Database size','Размер БД')}</dt><dd>{num(locale,run.database.database_bytes/1048576)} MiB</dd></div><div><dt>shared_buffers</dt><dd>{num(locale,run.database.shared_buffers_bytes/1048576)} MiB</dd></div><div><dt>{t('Buffer / DB size','Буферы / размер БД')}</dt><dd>{num(locale,run.database.buffers_to_database_ratio*100)}%</dd></div></>}
      <div><dt>{t('Topology','Топология')}</dt><dd>{topology?`${regional.length} × ${topology.partition_count}`:'—'}</dd></div>
      <div><dt>{t('Gateway count','Шлюзов')}</dt><dd>{topology?regional.reduce((sum,r)=>sum+r.gateways.length,0):'—'}</dd></div>
      {!native&&<div><dt>{scenario(run)==='read'?t('HTTP link RTT','RTT клиент / кэш / БД'):t('HTTP RTT (not used)','RTT HTTP (не используется)')}</dt><dd>{network?`${network.client_rtt_ms} / ${network.cache_rtt_ms} / ${network.db_rtt_ms} ${t('ms','мс')}`:'—'}</dd></div>}
    </dl>
    {!native&&Object.keys(network?.replication_rtt_ms??{}).length>0&&<div className="archive-replication-context">{Object.entries(network?.replication_rtt_ms??{}).map(([id,ms])=><span key={id}>{id} <b>+{ms} {t('ms','мс')}</b></span>)}</div>}
    {regional.length>0&&<details className="archive-topology"><summary><Layers3 size={14} aria-hidden="true"/>{t('Recorded topology','Топология на момент замера')} · rev {safeRevision(topology?.revision)??t('see source','см. JSON')}</summary>
      {regional.map(r=><div key={r.id}><strong>{r.id}</strong><small>{r.role} · {r.gateways.length} GW · {r.partitions.length} {t('shards','шард.')}</small><span>{r.partitions.map(p=>`P${p.id}: ${p.replicas.length} ${t('replicas','репл.')}`).join(' · ')}</span></div>)}
    </details>}
    <TopologyObservation run={run}/>
    {(!native||!!run.network_checks?.length)&&<NetworkObservations run={run}/>}
    </details>
  </section>;
}


/** Compare recorded absolute values; suppress deltas for incomplete or different request plans. */
export function RunComparison({selected,comparison}:{selected:Run;comparison:Run}) {
  const {t,locale}=useI18n();
  const same=sameRequestPlan(selected,comparison);
  const valid=comparableRuns(selected,comparison);
  const display=(value:number|undefined,unit:string)=>value===undefined?'—':num(locale,value)+(unit?' '+unit:'');
  return <section className="archive-comparison">
    <h3>{t('Compare recorded runs','Сравнение сохранённых прогонов')}</h3>
    <div className="archive-compare-context"><RunFacts key={comparison.id} run={comparison} slot="B"/></div>
    <p className={valid?'archive-comparison-note':'archive-comparison-note warn'}>{!same?t('Different or unverified request plans: absolute values only.','Параметры нагрузки отличаются или не подтверждены: только абсолютные значения.'):!valid?t('At least one run is incomplete or invalid: no relative conclusion.','Хотя бы один прогон неполный или невалидный: без относительного вывода.'):t('Same request plan; WAN, placement and machine load may differ. Delta is selected A relative to B, not proof of causation.','План нагрузки совпадает; WAN, размещение и нагрузка машины могут отличаться. Δ — A относительно B, не доказательство причинности.')}</p>
    <ComparisonConditions a={selected} b={comparison}/>
    <ComparisonChart key={scenario(selected)} a={selected} b={comparison}/>
    <RecordSetDownloads kind="comparison" runs={[selected,comparison]}/>
    <details className="archive-comparison-exact"><summary><ChevronRight size={14} aria-hidden="true"/>{t('Exact A/B values','Точные значения A/B')}</summary>
    <Table label={t('Exact A/B values','Точные значения A/B')} heads={[t('Metric','Метрика'),`A · #${shortID(selected)}`,`B · #${shortID(comparison)}`,'Δ A/B']}>
      {comparisonRows(selected,comparison,t).map(row=>{
        const delta=comparisonDelta(row,valid);
        const good=delta!==undefined&&delta!==0&&(row.lower?delta<0:delta>0);
        return <tr key={row.label}><th scope="row">{row.label}</th><td>{display(row.a,row.unit)}</td><td>{display(row.b,row.unit)}</td><td className={delta===undefined||delta===0?'':good?'green':'amber'}>{delta===undefined?'—':`${delta>0?'+':''}${num(locale,delta,1)}%`}</td></tr>;
      })}
    </Table>
    </details>
  </section>;
}

function ArchivedDetail({run}:{run:Run}) {
  const {t,locale,lang}=useI18n();
  const [metric,setMetric]=useState<Metric>('latency');
  const ms=t('ms','мс');
  const value=(n:number|undefined)=>n===undefined?'—':num(locale,n)+` ${ms}`;
  if(scenario(run)==='stress')return <><div className="row"><ReportButton run={run}/></div>{run.error&&<Problem>{problemText(run.error,lang)}</Problem>}<StressResults run={run} compact/><RawRunDownload run={run}/></>;
  if(scenario(run)==='read')return <><PulseDashboard run={run}/>
    <div className="row"><ReportButton run={run}/></div>
    {run.error&&<Problem>{problemText(run.error,lang)}</Problem>}
    {run.workload_plan&&<WorkloadPlanSummary plan={run.workload_plan}/>}
    {run.series&&run.series.length>0&&<section className="archive-chart"><label>{t('Timeline metric','Показатель динамики')}<select value={metric} onChange={event=>setMetric(event.target.value as Metric)}>
      <option value="latency">HTTP p95</option><option value="rps">RPS</option><option value="sql">SQL / 100</option><option value="hits">{t('Hit rate','Попадания')}</option><option value="errors">{t('Errors','Ошибки')}</option>
    </select></label><PhaseTimeline series={run.series} metric={metric}/></section>}
    <PGWorkPanel results={run.results??[]}/>
    <LatencyDistributionPanel results={run.results??[]}/>
    <BenchmarkResults results={run.results??[]} run={run}/>
  </>;
  const ack=run.write_ack;
  return <>
    <div className="row"><ReportButton run={run}/></div>
    {run.error&&<Problem>{problemText(run.error,lang)}</Problem>}
    {ack&&<div className="archive-repl-ack"><span>{t('Master ACK','ACK master')} <strong>{ack.success} / {ack.attempted}</strong></span><span>p50 <strong>{value(ack.success?ack.p50_ms:undefined)}</strong></span><span>p95 <strong>{value(ack.success?ack.p95_ms:undefined)}</strong></span><span>p99 <strong>{value(ack.success?ack.p99_ms:undefined)}</strong></span></div>}
    {!!run.write_observations?.length&&<div className="archive-chart"><ReplicationTrace run={run}/></div>}
    {!!run.replication_results?.length&&<Table heads={[t('Region','Регион'),t('Attempted','Записей'),t('Delivered','Доставлено'),t('Mismatches','Расхождения'),t('Timeouts','Таймауты'),t('Cancelled','Прервано'),'p50','p95','p99']}>
      {run.replication_results.map(r=><tr key={r.region}><th scope="row">{r.region}</th><td>{r.attempted}</td><td>{r.delivered}</td><td>{r.mismatches}</td><td>{r.timeouts}</td><td>{r.cancelled??0}</td><td>{value(r.delivered?r.p50_ms:undefined)}</td><td>{value(r.delivered?r.p95_ms:undefined)}</td><td>{value(r.delivered?r.p99_ms:undefined)}</td></tr>)}
    </Table>}
    <RawRunDownload run={run}/>
  </>;
}

export function RunJournal({current,prepare,canPrepare=false}:{current?:Run;prepare?:(run:Run)=>void;canPrepare?:boolean}) {
  const {t,locale}=useI18n();
  const dialog=useRef<HTMLDialogElement>(null);
  const trigger=useRef<HTMLButtonElement>(null);
  const titleID=useId();
  const [open,setOpen]=useState(false);
  const [params,setParams]=useSearchParams();
  const archiveRequested=params.get('archive');
  const clearArchive=()=>{if(archiveRequested)setParams(previous=>{const next=new URLSearchParams(previous);next.delete('archive');return next;},{replace:true});};
  useEffect(()=>{if(archiveRequested&&!dialog.current?.open)dialog.current?.showModal();},[archiveRequested]);
  const closingForDraft=useRef(false);
  const [picked,setPicked]=useState<string>();
  const [compareID,setCompareID]=useState('');
  const history=useQuery<readonly Run[]>('/benchmark/runs/history');
  const storage=useQuery<{persistent:boolean;saved_runs:number;error?:string}>('/benchmark/runs/history/status');
  const historyRefresh=history.refresh,storageRefresh=storage.refresh;
  useEffect(()=>{
    if(current?.id&&current.state!=='idle'&&current.state!=='running'){historyRefresh();storageRefresh();}
  },[current?.id,current?.state,historyRefresh,storageRefresh]);
  const entries=history.data??[];
  const selected=entries.find(r=>r.id===(archiveRequested??picked))??(archiveRequested?undefined:entries[0]);
  const selectedID=selected?.id;
  const compared=entries.find(r=>scenario(r)!=='stress'&&r.id===compareID&&r.id!==selectedID&&selected&&scenario(r)===scenario(selected));
  const detail=useQuery<Run>((open||!!archiveRequested)&&selectedID?`/benchmark/runs/${encodeURIComponent(selectedID)}`:undefined);
  // Never attach a stale or mismatched JSON response to another selected
  // record, even while the exact details request is changing.
  const selectedDetail=detail.data?.id===selectedID?detail.data:undefined;
  const selection=selectedDetail??selected;
  const selectRun=(id:string)=>{setOpen(true);setPicked(id);setCompareID('');clearArchive();};

  return <>
    <button ref={trigger} className="button history-trigger" type="button" onClick={()=>{dialog.current?.showModal();setOpen(true);historyRefresh();storageRefresh();}}><History size={17} aria-hidden="true"/>{t('Run journal','Журнал прогонов')}{entries.length>0&&<span>{entries.length}</span>}</button>
    <dialog ref={dialog} className="run-history-dialog" aria-labelledby={titleID} onClose={()=>{setOpen(false);setPicked(undefined);setCompareID('');if(!closingForDraft.current)clearArchive();closingForDraft.current=false;trigger.current?.focus();}} onClick={event=>{if(event.target===event.currentTarget)dialog.current?.close();}}>
      <div className="run-history-inner">
        <header className="history-header"><div><History size={22} aria-hidden="true"/><div><h2 id={titleID}>{t('Run journal','Журнал прогонов')}</h2><p>{storage.data?.persistent?t('Last 8 terminal runs, stored locally across generator restarts.','Последние 8 завершённых прогонов сохраняются локально после перезапуска нагрузчика.'):storage.data?t('Last 8 terminal runs in memory. Export JSON to retain data after restart.','Последние 8 завершённых прогонов в памяти. Скачайте JSON для сохранения после перезапуска.'):t('Last 8 terminal runs. Storage status is not yet confirmed.','Последние 8 завершённых прогонов. Статус хранения пока не подтверждён.')}</p></div></div><button type="button" className="icon-button" aria-label={t('Close journal','Закрыть журнал')} onClick={()=>dialog.current?.close()}><X size={20} aria-hidden="true"/></button></header>
        {storage.data?.error?<div className="history-storage-warning"><Problem>{t('The latest journal save failed. Measurements remain in memory; download their JSON or HTML before restarting.','Последнее сохранение журнала не удалось. Замеры остаются в памяти: скачайте JSON или HTML до перезапуска.')}</Problem></div>:storage.data?.persistent?<div className="history-storage-status"><Badge label={t('Local journal','Локальный журнал')} tone="good"/><small>{storage.data.saved_runs}/8 {t('saved on disk','сохранено на диске')}</small></div>:storage.error?<div className="history-storage-status"><small>{t('Storage status unavailable; export important records.','Статус хранения недоступен; экспортируйте важные прогоны.')}</small></div>:null}
        {history.error?<div className="panel-body"><Problem>{history.error}</Problem><button type="button" onClick={historyRefresh}>{t('Retry','Повторить')}</button></div>:!history.data?<Empty>{t('Loading journal…','Загрузка журнала…')}</Empty>:entries.length===0?<Empty>{archiveRequested?t('This recorded run is no longer available in the retained journal.','Этот сохранённый прогон больше недоступен в текущем журнале.'):t('No completed experiments yet. Close the journal and run a test to record the first result.','Пока нет прогонов. Закройте журнал и выполните тест, чтобы получить первую запись.')}</Empty>:
          <div className="history-layout">
            <aside className="history-list" aria-label={t('Recorded runs','Список прогонов')}>{entries.map(run=><button type="button" key={run.id} className="history-item" aria-pressed={run.id===selectedID} onClick={()=>{if(run.id)selectRun(run.id);}}>
              <span><strong>{experimentName(run,t)}</strong><Badge label={run.state} tone={statusTone(run)}/></span><small>{dateLabel(run,locale)} · #{shortID(run)}</small>
              <span className="history-item-result">{scenario(run)==='read'?<>
                {t('Warm p95','Прогретый p95')} <b>{latency(run,'warm')===undefined?'—':num(locale,latency(run,'warm')??0)+` ${t('ms','мс')}`}</b>
              </>:scenario(run)==='stress'?<><span>{t('Target GET / PUT','Цель GET / PUT')}: <b>{run.settings.stress?`${run.settings.stress.saturate_read?t('Max','Макс.'):run.settings.stress.read_rps} / ${run.settings.stress.saturate_write?t('Max','Макс.'):run.settings.stress.write_rps}`:'—'}</b> RPS</span><span>{t('Successful GET / PUT','Успешные GET / PUT')}: <b>{run.stress?`${num(locale,run.stress.read.success_rps)} / ${num(locale,run.stress.write.success_rps)}`:'—'}</b> RPS</span></>:<>{t('Confirmed','Подтверждено')} <b>{run.write_ack?`${run.write_ack.success}/${run.write_ack.attempted}`:'—'}</b></>}{run.topology&&<small>{run.topology.regions.length} × {run.topology.partition_count}</small>}</span><small className="history-item-network">{networkCaption(run,t)}</small>
            </button>)}</aside>
            <div className="history-detail">{archiveRequested&&!selection&&<Empty>{t('This recorded run is no longer available in the retained journal. Select another archived run.','Этот сохранённый прогон больше недоступен в текущем журнале. Выберите другой прогон.')}</Empty>}{selection&&<><RunFacts key={`facts-${selection.id}`} run={selection} slot="A"/>
              {scenario(selection)==='stress'?<section className="repeatability-panel"><header className="repeatability-head"><div><h3>{t('Reuse native stress settings','Повтор настроек нагрузки gRPC')}</h3></div>{prepare&&<button type="button" className="button" disabled={!canPrepare||!selection.settings.stress} onClick={()=>{closingForDraft.current=true;prepare(selection);setParams(previous=>{const next=new URLSearchParams(previous);next.set('scenario','stress');next.delete('archive');return next;},{replace:true});dialog.current?.close();}}><RotateCcw size={15} aria-hidden="true"/>{t('Reuse settings','Повторить настройки')}</button>}</header><p className="repeatability-note">{t('Prepares a draft only; no automatic start. Relative comparisons are not enabled for independent native stress runs.','Подготавливает только черновик, без автоматического запуска. Относительные сравнения независимых нагрузочных прогонов gRPC отключены.')}</p></section>:<>
              <label className="history-compare-select">{t('Compare A with another recorded run (B)','Сравнить A с другим прогоном (B)')}<select value={compared?.id??''} onChange={event=>setCompareID(event.target.value)}>
                <option value="">{t('Select a run…','Выберите прогон…')}</option>{entries.filter(r=>r.id!==selectedID&&scenario(r)===scenario(selection)).map(r=><option key={r.id} value={r.id}>{dateLabel(r,locale)} · #{shortID(r)} · {experimentName(r,t)} · {networkCaption(r,t)}</option>)}
              </select></label>
              {compared&&<RunComparison selected={selection} comparison={compared}/>}
              <RepeatabilityPanel selected={selection} history={entries} select={selectRun} canPrepare={canPrepare} prepare={prepare?()=>{closingForDraft.current=true;prepare(selection);setParams(previous=>{const next=new URLSearchParams(previous);next.set('scenario',scenario(selection));next.delete('archive');return next;},{replace:true});dialog.current?.close();}:undefined}/></>}

              {detail.error?<Problem>{detail.error}</Problem>:selectedDetail?<ArchivedDetail key={`detail-${selectedDetail.id}`} run={selectedDetail}/>:detail.data?<Problem>{t('The returned record differs from the selected ID.','Возвращённая запись не соответствует выбранному ID.')}</Problem>:<Empty>{t('Loading recorded measurements…','Загрузка сохранённых измерений…')}</Empty>}
            </>}</div>
          </div>}
      </div>
    </dialog>
  </>;
}
