import { LatencyDistributionPanel } from './benchmark-distribution';
import { useEffect, useId, useRef, useState } from 'react';
import { CalendarClock, History, Layers3, X } from 'lucide-react';
import { useSearchParams } from 'react-router';
import { useQuery } from './api';
import type { Result, Run } from './benchmark';
import type { Metric } from './benchmark-plot';
import { BenchmarkResults } from './benchmark-results';
import { ReportButton } from './benchmark-report';
import { PhaseTimeline } from './benchmark-timeline';
import { ReplicationTrace } from './benchmark-replication-trace';
import { patternName, WorkloadPlanSummary } from './benchmark-workload';
import { PGWorkPanel, pgWorkValue } from './benchmark-pgwork';
import { modes, phaseLabel } from './benchmark-chart-utils';
import { problemText, useI18n, type Translate } from './i18n';
import { Badge, Empty, Problem, Table } from './ui';

const scenario=(r:Run)=>r.settings.scenario==='replication'?'replication':'read';
const experimentName=(r:Run,t:Translate)=>scenario(r)==='replication'?t('Write & replicate','Записи и репликация'):r.settings.view==='basic'?t('Basic profile','Базовый профиль'):t('Profile overview','Расширенный профиль');
const num=(locale:string,n:number,digits=2)=>n.toLocaleString(locale,{maximumFractionDigits:digits,minimumFractionDigits:0});
function dateLabel(run:Run,locale:string):string {
  const date=new Date(run.started_at??'');
  return Number.isNaN(date.getTime())?'—':new Intl.DateTimeFormat(locale,{month:'short',day:'numeric',hour:'2-digit',minute:'2-digit',second:'2-digit'}).format(date);
}
const shortID=(r:Run)=>r.id?.slice(0,8)??'—';
const findPhase=(r:Run,m:Result['mode'])=>r.results?.find(item=>item.mode===m);
const latency=(r:Run,m:Result['mode'])=>{const p=findPhase(r,m);return p?.success?p.p95_ms:undefined;};
const statusTone=(r:Run)=>r.state==='done'?'good':r.state==='error'?'bad':'warn';

export function sameRequestPlan(a:Run,b:Run):boolean {
  if(scenario(a)!==scenario(b)||a.settings.requests!==b.settings.requests)return false;
  if(scenario(a)==='replication')return a.replication_plan?.protocol===b.replication_plan?.protocol&&a.replication_plan?.shard_strategy===b.replication_plan?.shard_strategy&&
    (a.replication_plan?.shard_strategy!=='fixed_round_robin'||a.topology?.partition_count===b.topology?.partition_count);
  const sameTrace=a.workload_plan?.trace_version===b.workload_plan?.trace_version&&a.workload_plan?.trace_sha256===b.workload_plan?.trace_sha256;
  return sameTrace&&a.settings.view===b.settings.view&&(a.settings.access_pattern??'hot')===(b.settings.access_pattern??'hot')&&a.settings.seed===b.settings.seed&&a.settings.concurrency===b.settings.concurrency&&
    (a.settings.rate_mode??'fixed')===(b.settings.rate_mode??'fixed')&&a.settings.rps===b.settings.rps;
}

function RunFacts({run}:{run:Run}) {
  const {t,locale}=useI18n();
  const settings=run.settings;
  const network=settings.network;
  const topology=run.topology;
  const regional=topology?.regions??[];
  const stamp=run.finished_at?new Date(run.finished_at):undefined;
  const finished=stamp&&!Number.isNaN(stamp.getTime())?new Intl.DateTimeFormat(locale,{hour:'2-digit',minute:'2-digit',second:'2-digit'}).format(stamp):'—';
  return <section className="archive-facts" aria-label={t('Recorded run settings','Зафиксированные настройки прогона')}>
    <header><div><h3>{experimentName(run,t)}</h3><span><CalendarClock size={13} aria-hidden="true"/>{dateLabel(run,locale)} · #{shortID(run)}</span></div><Badge label={run.state} tone={statusTone(run)}/></header>
    <dl><div><dt>{t('Completed','Завершено')}</dt><dd>{run.completed} / {run.total}</dd></div><div><dt>{t('Finished at','Время окончания')}</dt><dd>{finished}</dd></div>
      <div><dt>{scenario(run)==='read'?t('Requests / phase','Запросов за этап'):t('Writes','Записей')}</dt><dd>{settings.requests}</dd></div>
      {scenario(run)==='read'&&<><div><dt>{t('Rate','Нагрузка')}</dt><dd>{settings.rate_mode==='unlimited'?t('Unlimited','Без лимита'):`${settings.rps} RPS`}</dd></div><div><dt>{t('Concurrent','Параллельных')}</dt><dd>{settings.concurrency}</dd></div><div><dt>Seed</dt><dd>{settings.seed}</dd></div><div><dt>{t('Key access','Доступ к ключам')}</dt><dd>{patternName(settings.access_pattern,t)}</dd></div></>}
      {run.workload_plan&&<><div><dt>{t('Unique / repeated IDs','Уникальные / повторные ID')}</dt><dd>{run.workload_plan.unique_profiles} / {run.workload_plan.repeat_requests}</dd></div><div><dt>{t('Trace fingerprint','Отпечаток последовательности')}</dt><dd><code title={run.workload_plan.trace_sha256}>#{run.workload_plan.trace_sha256.slice(0,10)}</code></dd></div></>}
      {run.replication_plan&&<><div><dt>{t('Probe protocol','Протокол измерения')}</dt><dd>{run.replication_plan.protocol}</dd></div><div><dt>{t('Connection outside timing','Подключение вне замера')}</dt><dd>{run.replication_plan.connect_ms===undefined?'—':num(locale,run.replication_plan.connect_ms)+' '+t('ms','мс')}</dd></div></>}
      <div><dt>{t('Topology','Топология')}</dt><dd>{topology?`${regional.length} × ${topology.partition_count}`:'—'}</dd></div>
      <div><dt>{t('Gateway count','Шлюзов')}</dt><dd>{topology?regional.reduce((sum,r)=>sum+r.gateways.length,0):'—'}</dd></div>
      <div><dt>{scenario(run)==='read'?t('HTTP link RTT','RTT клиент / кэш / БД'):t('HTTP RTT (not used)','RTT HTTP (не используется)')}</dt><dd>{network?`${network.client_rtt_ms} / ${network.cache_rtt_ms} / ${network.db_rtt_ms} ${t('ms','мс')}`:'—'}</dd></div>
    </dl>
    {Object.keys(network?.replication_rtt_ms??{}).length>0&&<div className="archive-replication-context">{Object.entries(network?.replication_rtt_ms??{}).map(([id,ms])=><span key={id}>{id} <b>+{ms} {t('ms','мс')}</b></span>)}</div>}
    {regional.length>0&&<details className="archive-topology"><summary><Layers3 size={14} aria-hidden="true"/>{t('Recorded topology','Топология на момент замера')} · rev {topology?.revision}</summary>
      {regional.map(r=><div key={r.id}><strong>{r.id}</strong><small>{r.role} · {r.gateways.length} GW · {r.partitions.length} {t('shards','шард.')}</small><span>{r.partitions.map(p=>`P${p.id}: ${p.replicas.length} ${t('replicas','репл.')}`).join(' · ')}</span></div>)}
    </details>}
  </section>;
}

type CompareRow={label:string;unit:string;a:number|undefined;b:number|undefined;lower?:boolean};
function comparisonRows(a:Run,b:Run,t:Translate):CompareRow[] {
  const ms=t('ms','мс');
  if(scenario(a)==='replication') {
    const targets=[...new Set([...(a.replication_results??[]).map(r=>r.region),...(b.replication_results??[]).map(r=>r.region)])];
    const get=(r:Run,id:string)=>r.replication_results?.find(x=>x.region===id);
    return [
      {label:t('Master ACK p95','p95 подтверждения master'),unit:ms,a:a.write_ack?.success?a.write_ack.p95_ms:undefined,b:b.write_ack?.success?b.write_ack.p95_ms:undefined,lower:true},
      {label:t('Confirmed writes','Подтверждённые записи'),unit:'',a:a.write_ack?.success,b:b.write_ack?.success,lower:false},
      ...targets.flatMap(region=>[
        {label:`${region} · RTT`,unit:ms,a:a.settings.network?.replication_rtt_ms?.[region],b:b.settings.network?.replication_rtt_ms?.[region]},
        {label:`${region} · ${t('delivery p95','доставка p95')}`,unit:ms,a:get(a,region)?.delivered?get(a,region)?.p95_ms:undefined,b:get(b,region)?.delivered?get(b,region)?.p95_ms:undefined,lower:true},
        {label:`${region} · ${t('delivered','доставлено')}`,unit:'',a:get(a,region)?.delivered,b:get(b,region)?.delivered,lower:false},
      ]),
    ];
  }
  return modes.flatMap(mode=>[
    {label:`${phaseLabel(mode,t)} · HTTP p95`,unit:ms,a:latency(a,mode),b:latency(b,mode),lower:true},
    {label:`${phaseLabel(mode,t)} · RPS`,unit:'RPS',a:findPhase(a,mode)?.rps,b:findPhase(b,mode)?.rps,lower:false},
    {label:`${phaseLabel(mode,t)} · SQL SELECT`,unit:'',a:findPhase(a,mode)?.pg_selects,b:findPhase(b,mode)?.pg_selects,lower:true},
    ...(a.results?.some(r=>r.pg_work)||b.results?.some(r=>r.pg_work)?[
      {label:`${phaseLabel(mode,t)} · PG exec / 100`,unit:ms,a:pgWorkValue(findPhase(a,mode),'execution'),b:pgWorkValue(findPhase(b,mode),'execution'),lower:true},
      {label:`${phaseLabel(mode,t)} · ${t('PG buffers / 100','PG буферы / 100')}`,unit:'',a:pgWorkValue(findPhase(a,mode),'buffers'),b:pgWorkValue(findPhase(b,mode),'buffers'),lower:true},
    ]:[]),
  ]);
}

/** Compare recorded absolute values; suppress deltas for incomplete or different request plans. */
export function RunComparison({selected,comparison}:{selected:Run;comparison:Run}) {
  const {t,locale}=useI18n();
  const same=sameRequestPlan(selected,comparison);
  const valid=same&&selected.state==='done'&&comparison.state==='done';
  const display=(value:number|undefined,unit:string)=>value===undefined?'—':num(locale,value)+(unit?' '+unit:'');
  return <section className="archive-comparison">
    <h3>{t('Compare recorded runs','Сравнение сохранённых прогонов')}</h3>
    <div className="archive-compare-context"><RunFacts run={comparison}/></div>
    <p className={valid?'archive-comparison-note':'archive-comparison-note warn'}>{!same?t('Different request plans: absolute values only.','Параметры нагрузки отличаются: только абсолютные значения.'):!valid?t('At least one run is incomplete or invalid: no relative conclusion.','Хотя бы один прогон неполный или невалидный: без относительного вывода.'):t('Same request plan; WAN, placement and machine load may differ. Delta is selected A relative to B, not proof of causation.','План нагрузки совпадает; WAN, размещение и нагрузка машины могут отличаться. Δ — A относительно B, не доказательство причинности.')}</p>
    <Table heads={[t('Metric','Метрика'),`A · #${shortID(selected)}`,`B · #${shortID(comparison)}`,'Δ A/B']}>
      {comparisonRows(selected,comparison,t).map(row=>{
        const delta=valid&&row.lower!==undefined&&row.a!==undefined&&row.b!==undefined&&row.b>0?(row.a/row.b-1)*100:undefined;
        const good=delta!==undefined&&delta!==0&&(row.lower?delta<0:delta>0);
        return <tr key={row.label}><th scope="row">{row.label}</th><td>{display(row.a,row.unit)}</td><td>{display(row.b,row.unit)}</td><td className={delta===undefined||delta===0?'':good?'green':'amber'}>{delta===undefined?'—':`${delta>0?'+':''}${num(locale,delta,1)}%`}</td></tr>;
      })}
    </Table>
  </section>;
}

function ArchivedDetail({run}:{run:Run}) {
  const {t,locale,lang}=useI18n();
  const [metric,setMetric]=useState<Metric>('latency');
  const ms=t('ms','мс');
  const value=(n:number|undefined)=>n===undefined?'—':num(locale,n)+` ${ms}`;
  if(scenario(run)==='read')return <>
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
    <a className="button" download={`oracache-replication-${shortID(run)}.json`} href={'data:application/json;charset=utf-8,'+encodeURIComponent(JSON.stringify(run,null,2))}>{t('Download run JSON','Скачать JSON прогона')}</a>
  </>;
}

export function RunJournal({current}:{current?:Run}) {
  const {t,locale}=useI18n();
  const dialog=useRef<HTMLDialogElement>(null);
  const titleID=useId();
  const [open,setOpen]=useState(false);
  const [params,setParams]=useSearchParams();
  const archiveRequested=params.get('archive');
  const clearArchive=()=>{if(archiveRequested)setParams(previous=>{const next=new URLSearchParams(previous);next.delete('archive');return next;},{replace:true});};
  useEffect(()=>{if(archiveRequested&&!dialog.current?.open)dialog.current?.showModal();},[archiveRequested]);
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
  const compared=entries.find(r=>r.id===compareID&&r.id!==selectedID&&selected&&scenario(r)===scenario(selected));
  const detail=useQuery<Run>((open||!!archiveRequested)&&selectedID?`/benchmark/runs/${encodeURIComponent(selectedID)}`:undefined);
  const selection=detail.data??selected;
  return <>
    <button className="button history-trigger" type="button" onClick={()=>{dialog.current?.showModal();setOpen(true);historyRefresh();storageRefresh();}}><History size={17} aria-hidden="true"/>{t('Run journal','Журнал прогонов')}{entries.length>0&&<span>{entries.length}</span>}</button>
    <dialog ref={dialog} className="run-history-dialog" aria-labelledby={titleID} onClose={()=>{setOpen(false);setPicked(undefined);setCompareID('');clearArchive();}} onClick={event=>{if(event.target===event.currentTarget)dialog.current?.close();}}>
      <div className="run-history-inner">
        <header className="history-header"><div><History size={22} aria-hidden="true"/><div><h2 id={titleID}>{t('Run journal','Журнал прогонов')}</h2><p>{storage.data?.persistent?t('Last 8 terminal runs, stored locally across generator restarts.','Последние 8 завершённых прогонов сохраняются локально после перезапуска нагрузчика.'):storage.data?t('Last 8 terminal runs in memory. Export JSON to retain data after restart.','Последние 8 завершённых прогонов в памяти. Скачайте JSON для сохранения после перезапуска.'):t('Last 8 terminal runs. Storage status is not yet confirmed.','Последние 8 завершённых прогонов. Статус хранения пока не подтверждён.')}</p></div></div><button type="button" className="icon-button" aria-label={t('Close journal','Закрыть журнал')} onClick={()=>dialog.current?.close()}><X size={20} aria-hidden="true"/></button></header>
        {storage.data?.error?<div className="history-storage-warning"><Problem>{t('The latest journal save failed. Measurements remain in memory; download their JSON or HTML before restarting.','Последнее сохранение журнала не удалось. Замеры остаются в памяти: скачайте JSON или HTML до перезапуска.')}</Problem></div>:storage.data?.persistent?<div className="history-storage-status"><Badge label={t('Local journal','Локальный журнал')} tone="good"/><small>{storage.data.saved_runs}/8 {t('saved on disk','сохранено на диске')}</small></div>:storage.error?<div className="history-storage-status"><small>{t('Storage status unavailable; export important records.','Статус хранения недоступен; экспортируйте важные прогоны.')}</small></div>:null}
        {history.error?<div className="panel-body"><Problem>{history.error}</Problem><button type="button" onClick={historyRefresh}>{t('Retry','Повторить')}</button></div>:!history.data?<Empty>{t('Loading journal…','Загрузка журнала…')}</Empty>:entries.length===0?<Empty>{archiveRequested?t('This recorded run is no longer available in the retained journal.','Этот сохранённый прогон больше недоступен в текущем журнале.'):t('No completed experiments yet. Close the journal and run a test to record the first result.','Пока нет прогонов. Закройте журнал и выполните тест, чтобы получить первую запись.')}</Empty>:
          <div className="history-layout">
            <aside className="history-list" aria-label={t('Recorded runs','Список прогонов')}>{entries.map(run=><button type="button" key={run.id} className="history-item" aria-pressed={run.id===selectedID} onClick={()=>{setOpen(true);setPicked(run.id);setCompareID('');clearArchive();}}>
              <span><strong>{experimentName(run,t)}</strong><Badge label={run.state} tone={statusTone(run)}/></span><small>{dateLabel(run,locale)} · #{shortID(run)}</small>
              <span className="history-item-result">{scenario(run)==='read'?<>
                {t('Warm p95','Прогретый p95')} <b>{latency(run,'warm')===undefined?'—':num(locale,latency(run,'warm')??0)+` ${t('ms','мс')}`}</b>
              </>:<>{t('Confirmed','Подтверждено')} <b>{run.write_ack?`${run.write_ack.success}/${run.write_ack.attempted}`:'—'}</b></>}{run.topology&&<small>{run.topology.regions.length} × {run.topology.partition_count}</small>}</span>
            </button>)}</aside>
            <div className="history-detail">{archiveRequested&&!selection&&<Empty>{t('This recorded run is no longer available in the retained journal. Select another archived run.','Этот сохранённый прогон больше недоступен в текущем журнале. Выберите другой прогон.')}</Empty>}{selection&&<><RunFacts run={selection}/>
              <label className="history-compare-select">{t('Compare A with another recorded run (B)','Сравнить A с другим прогоном (B)')}<select value={compared?.id??''} onChange={event=>setCompareID(event.target.value)}>
                <option value="">{t('Select a run…','Выберите прогон…')}</option>{entries.filter(r=>r.id!==selectedID&&scenario(r)===scenario(selection)).map(r=><option key={r.id} value={r.id}>{dateLabel(r,locale)} · #{shortID(r)} · {experimentName(r,t)}</option>)}
              </select></label>
              {compared&&<RunComparison selected={selection} comparison={compared}/>}
              {detail.error?<Problem>{detail.error}</Problem>:detail.data?<ArchivedDetail key={detail.data.id} run={detail.data}/>:<Empty>{t('Loading recorded measurements…','Загрузка сохранённых измерений…')}</Empty>}
            </>}</div>
          </div>}
      </div>
    </dialog>
  </>;
}
