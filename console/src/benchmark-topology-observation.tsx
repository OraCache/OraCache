import {ChevronRight} from 'lucide-react';
import type { Run } from './benchmark';
import type { BenchmarkTopology } from './benchmark-topology';
import { safeRevision } from './benchmark-repeatability';
import { useI18n, type Translate } from './i18n';
import { Badge, Table } from './ui';

export function topologyObservationLabel(run:Run,t:Translate):string {
  return run.topology_status==='matched'?t('Start/end snapshots match','Снимки до/после совпали'):
    run.topology_status==='changed'?t('Topology changed','Топология изменилась'):
    run.topology_status==='unavailable'?t('Topology observation unavailable','Наблюдение топологии недоступно'):
    run.topology_status==='start_only'?t('Only start observed','Только начальный снимок'):
    t('End snapshot not recorded','Конечный снимок не записан');
}
export function TopologyObservationBadge({run}:{run:Run}) {
  const {t}=useI18n();
  if(!run.topology)return null;
  const status=run.topology_status;
  return <span className="topology-observation-badge" title={t('Observed CP and Gateway maps at experiment boundaries; not continuous monitoring.','CP и карты Gateway наблюдались на границах эксперимента; это не непрерывный мониторинг.')}>
    <Badge label={topologyObservationLabel(run,t)} tone={status==='matched'?'good':status==='changed'||status==='unavailable'?'warn':'neutral'}/>
  </span>;
}
export function topologySnapshotRows(topology:BenchmarkTopology,which:string,t:Translate):string[][] {
  const yes=(value:boolean|undefined)=>value===undefined?'—':value?t('yes','да'):t('no','нет');
  return topology.regions.flatMap(region=>region.partitions.map(partition=>[
    which,`${region.id} / P${partition.id}`,partition.group_id,partition.leader||'—',partition.observed_term??'—',
    partition.membership_config_index??'—',yes(partition.membership_confirmed),yes(partition.membership_joint),yes(partition.membership_matches),
    partition.replicas.map(rep=>`${rep.id} · ${rep.role??'—'} · ${t('ready','готов')}: ${yes(rep.ready)} · Peer ${rep.peer_id??'—'} · ${rep.address??'—'}`).join('; '),
  ]));
}
export function gatewaySnapshotRows(topology:BenchmarkTopology,which:string,t:Translate):string[][] {
  return topology.regions.flatMap(region=>region.gateways.map(g=>[
    which,region.id,g.id,g.address??'—',safeRevision(g.route_revision)??'—',safeRevision(g.routing_revision)??'—',
    String(g.read_routes??'—'),String(g.write_routes??'—'),g.ready?t('ready','готов'):t('not ready','не готов'),g.issue??'—',
  ]));
}
export function TopologyObservation({run}:{run:Run}) {
  const {t,locale}=useI18n();
  if(!run.topology)return null;
  const start=t('Start','До'),end=t('End','После'),time=(value:string|undefined)=>value?new Date(value).toLocaleString(locale):'—';
  const partitions=[...topologySnapshotRows(run.topology,start,t),...(run.topology_end?topologySnapshotRows(run.topology_end,end,t):[])];
  const gateways=[...gatewaySnapshotRows(run.topology,start,t),...(run.topology_end?gatewaySnapshotRows(run.topology_end,end,t):[])];
  return <details className="topology-observation"><summary><strong><ChevronRight size={14} aria-hidden="true"/>{t('Topology observations','Наблюдения топологии')}</strong><TopologyObservationBadge run={run}/></summary>
    <p>{t('The generator records the actual CP topology and observed Gateway maps before and after the experiment. Equal snapshots do not prove that no transient change occurred.','Нагрузчик фиксирует фактическую топологию CP и карты Gateway до и после эксперимента. Совпадение снимков не доказывает отсутствие промежуточного изменения.')}</p>
    <p>{start}: {time(run.topology_start_at)} · {end}: {time(run.topology_end_at)}{run.topology_end?.error&&' · '+run.topology_end.error}</p>
    <h4>{t('Raft group observations','Наблюдения Raft-групп')}</h4>
    <Table label={t('Raft group observations','Наблюдения Raft-групп')} heads={[t('Snapshot','Снимок'),t('Region / shard','Регион / шард'),t('Group','Группа'),t('Leader','Лидер'),t('Term','Терм'),t('Config index','Индекс состава'),t('Confirmed','Подтверждён'),t('Joint','Joint'),t('Matches assignment','Совпадает с назначением'),t('Replicas','Реплики')]}>
      {partitions.map((row,index)=><tr key={index}>{row.map((cell,i)=>i===0?<th key={i} scope="row">{cell}</th>:<td key={i}>{cell}</td>)}</tr>)}
    </Table>
    <h4>{t('Gateway maps','Карты Gateway')}</h4>
    <Table label={t('Gateway maps','Карты Gateway')} heads={[t('Snapshot','Снимок'),t('Region','Регион'),'Gateway',t('Endpoint','Адрес'),'CP rev',t('Routing rev','Рев. маршрутов'),t('Read map','Карта чтения'),t('Write map','Карта записи'),t('Ready','Готов'),t('Issue','Причина')]}>
      {gateways.map((row,index)=><tr key={index}>{row.map((cell,i)=>i===0?<th key={i} scope="row">{cell}</th>:<td key={i}>{cell}</td>)}</tr>)}
    </Table>
  </details>;
}
