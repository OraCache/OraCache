import { useState } from 'react';
import type { ComponentType, ReactNode } from 'react';
import { ArrowDown, ArrowRight, ArrowUpRight, Boxes, CircleCheck, Cable, Database, Globe2, Layers3, Network, Server, ShieldCheck, Workflow } from 'lucide-react';
import { Link } from 'react-router';
import { displayedControl, freshControl, type Snapshot } from './api';
import { useI18n, type Translate } from './i18n';
import { Badge, clock, Panel } from './ui';
import { routeState } from './cluster-navigation';
import './service-architecture.css';

export function observedRegions(snapshot?: Snapshot) {
  const topology = snapshot?.config;
  return (topology?.regions ?? []).map(region => {
    const groups = topology?.partitions?.filter(group => group.region === region.region_id) ?? [];
    const nodes = topology?.nodes?.filter(node => node.region === region.region_id) ?? [];
    return {
      id: region.region_id,
      role: region.role === 'REGION_ROLE_MASTER' ? 'Master' : region.role === 'REGION_ROLE_SLAVE' ? 'Replica' : 'Unspecified',
      groups: groups.length,
      readyNodes: nodes.filter(node => node.state === 'ready').length,
      nodes: nodes.length,
      readableGroups: groups.filter(group => group.readable === true).length,
      writableGroups: groups.filter(group => group.writable === true).length,
      localRoutes: groups.filter(group => routeState(snapshot, group) === 'local').length,
      hasRoute: !!snapshot?.routes?.[region.region_id],
      routeRevision: snapshot?.routes?.[region.region_id]?.revision,
    };
  });
}

type Path = 'read' | 'write' | 'replicate' | 'control';
type Glyph = ComponentType<{ size?: number; 'aria-hidden'?: boolean }>;
interface Step { title: string; caption: string; detail: string; icon: Glyph; to: string; }
interface Flow { steps: readonly Step[]; edges: readonly string[]; note: string; outcome: string; }

function flowFor(path: Path, t: Translate): Flow {
  const client: Step = { title: t('Client','Клиент'), caption: 'gRPC', detail: t('Application / SDK','Приложение / SDK'), icon: Boxes, to: '/api-docs' };
  const gateway: Step = { title: 'Gateway', caption: t('Stateless','Без состояния'), detail: t('Hash + routing map','Хэш + карта маршрутов'), icon: Cable, to: '/shards' };
  const master: Step = { title: t('Master group','Группа Master'), caption: 'Raft', detail: t('Leader, local quorum','Лидер, локальный кворум'), icon: Layers3, to: '/shards' };
  const local: Step = { title: t('Regional group','Группа региона'), caption: 'Raft', detail: t('Local leader, strict GET','Локальный лидер, strict GET'), icon: Layers3, to: '/shards' };
  const state: Step = { title: t('Versioned store','Версионный Store'), caption: 'RAM · TTL', detail: t('Value or domain status','Значение или статус'), icon: Database, to: '/data' };
  if (path === 'read') return { steps:[client,gateway,local,state], edges:['Get / BatchGet','GetLocal','ReadIndex / lease'], outcome:t('HIT / MISS','HIT / MISS'), note:t('Local strict reads use the regional Raft group. A fallback route may go to another region; cache-aside database reads belong to the client, not OraCache.','Строгое локальное чтение выполняет Raft-группа региона. Резервный маршрут может вести в другой регион; при cache-aside к БД обращается клиент, а не OraCache.') };
  if (path === 'write') return { steps:[client,gateway,master,state], edges:['Put / Delete','PutLocal / DeleteLocal','Raft commit + apply'], outcome:t('ACK after local commit','ACK после commit'), note:t('The Gateway routes writes to the master group; the acknowledgement follows local Raft commit and apply. It does not wait for cross-region delivery.','Gateway направляет запись в master-группу; подтверждение следует после локальных Raft commit и apply. Межрегиональную доставку оно не ждёт.') };
  if (path === 'replicate') return { steps:[master,{title:'Outbox / Sender',caption:t('Async queue','Асинхронная очередь'),detail:t('Partition delivery','Доставка по партиции'),icon:Workflow,to:'/replication'},{title:'Receiver',caption:t('Slave leader','Лидер slave'),detail:t('Deduplication + apply','Дедупликация + apply'),icon:Network,to:'/replication'},{title:t('Slave group','Группа Slave'),caption:'Raft',detail:t('Independent local quorum','Независимый локальный кворум'),icon:Layers3,to:'/shards'}], edges:[t('Committed event','Событие после commit'),t('At-least-once','At-least-once'),t('Local Raft','Локальный Raft')], outcome:t('Eventual freshness','Eventual freshness'), note:t('Sender communicates directly with Receiver, not through Gateway. Raft groups are independent across regions; strong local reads do not mean global freshness.','Sender связывается с Receiver напрямую, не через Gateway. Raft-группы в регионах независимы: строгое локальное чтение не гарантирует глобальную свежесть.') };
  return { steps:[gateway,{title:'Control Plane',caption:'CP API',detail:'GetConfig · ReportHeartbeat',icon:ShieldCheck,to:'/topology'},{title:'CP Agent',caption:t('Embedded in Storage Node','Внутри Storage Node'),detail:t('Heartbeat + configuration','Heartbeat + конфигурация'),icon:Server,to:'/nodes'}], edges:['GetConfig → CP','CP Agent → CP'], outcome:t('Not on the hot path','Вне hot path'), note:t('Gateways pull the routing map; Storage Nodes report heartbeats through their embedded CP Agents. A last-known-good map keeps the data path independent of a synchronous Control Plane call.','Gateway опрашивает карту маршрутов; Storage Node отправляет heartbeat через встроенный CP Agent. По последней корректной карте операции не требуют синхронного запроса к Control Plane.') };
}

function FlowEdge({ text, reversed = false }: { text: string; reversed?: boolean }) {
  return <div className="architecture-edge" data-reversed={reversed}>
    <span>{text}</span><div className="architecture-edge-line" aria-hidden="true"><ArrowRight size={17} className="architecture-arrow"/><ArrowDown size={16} className="architecture-down"/></div>
  </div>;
}
function Stat({value,label}: {value:ReactNode;label:string}) {return <div className="architecture-stat"><b>{value}</b><small>{label}</small></div>;}

export function ServiceArchitecture({snapshot, benchmarkAvailable}: {snapshot?:Snapshot; benchmarkAvailable?:boolean}) {
  const { t,locale } = useI18n();
  const [path,setPath] = useState<Path>('read');
  const flow = flowFor(path,t);
  const regions = observedRegions(snapshot);
  const hasTopology=!!snapshot?.config;
  const actual = hasTopology&&freshControl(snapshot);
  const paths: readonly [Path,string][] = [['read','GET'],['write','PUT / DELETE'],['replicate',t('Replication','Репликация')],['control','Control Plane']];
  return <Panel className="service-architecture spaced" title={t('Architecture explorer','Архитектурная схема')} icon={<Network size={18}/>} action={<Badge label={t('Conceptual paths','Логические пути')} tone="neutral"/>}>
    <div className="architecture-summary">
      <Link to="/topology" className="architecture-control-card"><ShieldCheck size={26} aria-hidden="true"/><div><small>{t('Control plane','Плоскость управления')}</small><strong>Control Plane</strong><span>GetConfig · ReportHeartbeat · StateStore</span></div><Badge label={displayedControl(snapshot)}/><ArrowUpRight size={16} aria-hidden="true"/></Link>
      <div className="architecture-stats" aria-label={t('Observed cluster facts','Наблюдаемое состояние кластера')}>
        <Stat value={hasTopology?regions.length:'—'} label={t('regions','регионов')}/>
        <Stat value={snapshot?.config?.partition_count??'—'} label={t('partitions','партиций')}/>
        <Stat value={hasTopology?`${regions.reduce((n,r)=>n+r.readyNodes,0)} / ${regions.reduce((n,r)=>n+r.nodes,0)}`:'—'} label={t('ready nodes','узлов ready')}/>
        <Stat value={snapshot?.config?.revision??'—'} label={t('CP revision','ревизия CP')}/>
      </div>
    </div>
    <div className="architecture-flow-board" data-path={path}>
      <header><span><span className="architecture-index">{path==='control'?'01':'02'}</span> {path==='control'?t('Control path','Управление'):t('Data path','Данные')}</span><div className="architecture-choices" role="group" aria-label={t('Architecture path','Путь в архитектуре')}>
        {paths.map(([id,label])=><button type="button" key={id} aria-pressed={path===id} onClick={()=>setPath(id)}>{label}</button>)}
      </div></header>
      <div className="architecture-steps" data-count={flow.steps.length}>
        {flow.steps.map((step,index)=> <div className="architecture-step-wrap" key={`${path}-${index}`}>
          {index>0&&<FlowEdge text={flow.edges[index-1]!} reversed={path==='control'&&index===2}/>}
          <Link className="architecture-step" to={step.to}>
            <div className="architecture-step-icon"><step.icon size={23} aria-hidden={true}/><span>{String(index+1).padStart(2,'0')}</span></div>
            <b>{step.title}</b><span>{step.caption}</span><small>{step.detail}</small><ArrowUpRight className="architecture-step-link" size={14} aria-hidden="true"/>
          </Link>
        </div>)}
      </div>
      <div className="architecture-outcome"><span><CircleCheck size={16} aria-hidden="true"/>{flow.outcome}</span><p>{flow.note}</p></div>
      <div className="architecture-legend"><span><i/> {path==='replicate'?t('Asynchronous delivery','Асинхронная доставка'):path==='control'?t('Control requests','Запросы управления'):t('Call / application flow','Вызов / путь данных')}</span><span>{t('Illustrative path, not live traffic.','Логический путь, не трасса запросов.')}</span></div>
    </div>
    <div className="architecture-observed">
      <header><h3><Globe2 size={17} aria-hidden="true"/>{t('Regional footprint','Состояние регионов')}</h3><span>{actual?t('Observed by Control Plane','Данные Control Plane'):hasTopology?t('Last known snapshot','Последний известный снимок'):t('Awaiting observation','Ожидаем данные')}{snapshot?.topology_at&&` · ${clock(snapshot.topology_at,locale)}`}</span></header>
      {!regions.length?<p className="muted">{t('No regional topology has been observed.','Топология регионов пока не получена.')}</p>:<div className="architecture-region-list">
        {regions.map(region=><article key={region.id} className="architecture-region" data-region={region.id}>
          <header><Link to={'/shards?region='+encodeURIComponent(region.id)}><b>{region.id}</b><ArrowUpRight size={13} aria-hidden="true"/></Link><Badge label={region.role}/></header>
          <div className="architecture-region-details"><Link to={'/shards?region='+encodeURIComponent(region.id)}><Layers3 size={15} aria-hidden="true"/><b>{region.readableGroups}/{region.groups}</b><small>{t('readable groups','читаемых групп')}</small></Link><Link to={'/nodes?region='+encodeURIComponent(region.id)}><Server size={15} aria-hidden="true"/><b>{region.readyNodes}/{region.nodes}</b><small>{t('ready nodes','узлов ready')}</small></Link><Link to={'/shards?region='+encodeURIComponent(region.id)}><Cable size={15} aria-hidden="true"/><b>{actual&&region.hasRoute?`${region.localRoutes}/${region.groups}`:'—'}</b><small>{t('local GET + PUT route','лок. GET + маршрут PUT')}</small></Link></div>
          <footer>{region.hasRoute?t('Routing map revision','Ревизия карты маршрутов')+`: ${region.routeRevision??'—'}`:t('Gateway map not observed','Карта Gateway не наблюдается')}{region.role==='Master'&&` · ${region.writableGroups}/${region.groups} ${t('writable','доступно для записи')}`}{!actual&&hasTopology&&` · ${t('last snapshot','последний снимок')}`}</footer>
        </article>)}
      </div>}
    </div>
    <div className="architecture-links"><Link className="button" to="/topology">{t('Explore topology','Открыть топологию')}<ArrowRight size={15} aria-hidden="true"/></Link><Link className="button" to="/api-docs">{t('API contracts','Контракты API')}<ArrowRight size={15} aria-hidden="true"/></Link>{benchmarkAvailable&&<Link className="button subtle" to={path==='replicate'?'/benchmark?scenario=replication':'/benchmark?scenario=read'}>{t('Run a real measurement','Запустить реальные замеры')}<ArrowRight size={15} aria-hidden="true"/></Link>}</div>
  </Panel>;
}
