import {isTimed} from './benchmark-duration';
import {ArrowRight,Database,GitBranch} from 'lucide-react';
import {Link} from 'react-router';
import {useQuery} from './api';
import type {Run} from './benchmark';
import {completeEvidence,experimentScenario} from './benchmark-repeatability';
import {networkEvidence} from './benchmark-network-evidence';
import {useI18n} from './i18n';
import {Badge} from './ui';

export function latestArchivedExperiment(entries:readonly Run[],scenario:'read'|'replication'):Run|undefined {
  return entries.find(run=>!!run.id&&experimentScenario(run)===scenario&&['done','error','cancelled'].includes(run.state));
}
function EvidenceCard({run}:{run:Run}) {
  const {t,locale}=useI18n();
  const replica=experimentScenario(run)==='replication';
  const complete=completeEvidence(run);
  const boundary=complete&&run.topology_status==='matched'&&networkEvidence(run)==='verified';
  const stamp=run.finished_at?Date.parse(run.finished_at):NaN;
  const time=Number.isFinite(stamp)?new Intl.DateTimeFormat(locale,{dateStyle:'short',timeStyle:'short'}).format(stamp):'—';
  const fmt=(n:number|undefined,d=2)=>n!==undefined&&Number.isFinite(n)&&n>=0?n.toLocaleString(locale,{maximumFractionDigits:d}):'—';
  const direct=run.results?.find(r=>r.mode==='direct'),warm=run.results?.find(r=>r.mode==='warm');
  const net=run.settings.network;
  const ms=t('ms','мс');
  return <article className="overview-evidence-card" data-scenario={replica?'replication':'read'}>
    <header><span>{replica?<GitBranch size={16} aria-hidden="true"/>:<Database size={16} aria-hidden="true"/>}<strong>{replica?t('Last replication probe','Последняя проверка доставки'):t('Last HTTP comparison','Последний HTTP-замер')}</strong></span><Badge label={run.state} tone={complete?'good':run.state==='error'?'bad':'warn'}/></header>
    <div className="overview-evidence-meta">{time} · #{run.id!.slice(0,8)}{!replica&&' · '+(run.settings.view==='basic'?t('Basic','Базовый'):t('Overview','Расширенный'))+' · '+(isTimed(run.settings)?run.settings.pulse!.duration_sec+' '+t('s','с'):run.settings.requests)+' × 3'}{!replica&&net&&` · RTT ${net.client_rtt_ms}/${net.cache_rtt_ms}/${net.db_rtt_ms} ${ms}`}</div>
    {!replica?<div className="overview-evidence-metrics">
      <div><small>{t('HTTP p95 · direct / warm','HTTP p95 · БД / прогретый кэш')}</small><strong>{fmt(direct?.success?direct.p95_ms:undefined)} <i aria-hidden="true">{complete?'→':'/'}</i> {fmt(warm?.success?warm.p95_ms:undefined)} <small>{ms}</small></strong></div>
      <div><small>{t('SQL SELECT · direct / warm','SQL SELECT · БД / прогретый кэш')}</small><strong>{fmt(direct?.pg_selects,0)} <i aria-hidden="true">{complete?'→':'/'}</i> {fmt(warm?.pg_selects,0)}</strong></div>
    </div>:<div className="overview-evidence-replication">
      <div><small>Master ACK</small><strong>{run.write_ack?`${run.write_ack.success}/${run.write_ack.attempted}`:'—'}</strong></div>
      {(run.replication_results??[]).map(r=><div key={r.region}><small>{r.region}</small><strong>{r.delivered}/{r.attempted}</strong><small>p95 {fmt(r.delivered?r.p95_ms:undefined)} {ms}</small>{net&&<small>RTT +{fmt(net.replication_rtt_ms?.[r.region]??0,0)} {ms}</small>}</div>)}
    </div>}
    <footer><small>{!complete?t('Incomplete/unverified · absolute observations','Неполный/неподтверждённый · абсолютные замеры'):boundary?t('WAN and topology boundaries checked','Границы WAN и топологии проверены'):t('Recorded result · boundary details in journal','Сохранённый замер · границы в журнале')}</small>
      <Link to={`/benchmark?scenario=${replica?'replication':'read'}&archive=${encodeURIComponent(run.id!)}`}>{t('Open record','Открыть запись')}<ArrowRight size={14} aria-hidden="true"/></Link></footer>
  </article>;
}
export function OverviewEvidence({entries,error}:{entries?:readonly Run[];error?:string}) {
  const {t}=useI18n();
  const read=latestArchivedExperiment(entries??[],'read'),replication=latestArchivedExperiment(entries??[],'replication');
  return <div className="overview-lab-evidence" aria-label={t('Recorded demo evidence, not live RPC metrics','Сохранённые демо-замеры, не текущие RPC-метрики')}>
    <div className="overview-evidence-label"><small>{error?t('Last available journal snapshot','Последний доступный снимок журнала'):t('Recorded experiments · not live cluster telemetry','Сохранённые эксперименты · не текущая телеметрия кластера')}</small></div>
    {read||replication?<div className="overview-evidence-grid">{read&&<EvidenceCard run={read}/>} {replication&&<EvidenceCard run={replication}/>}</div>:
      <p>{error?t('Journal unavailable. Open the benchmark to inspect the stand.','Журнал недоступен. Откройте тест кэша для проверки стенда.'):entries?t('No saved experiments yet.','Пока нет сохранённых экспериментов.'):t('Loading recorded experiments…','Загрузка сохранённых экспериментов…')}</p>}
  </div>;
}
export function OverviewBenchmarkEvidence() {
  const history=useQuery<readonly Run[]>('/benchmark/runs/history',10000);
  return <OverviewEvidence entries={history.data} error={history.error}/>;
}
