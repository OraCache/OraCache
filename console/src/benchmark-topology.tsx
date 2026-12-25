import {NetworkObservationBadge} from './benchmark-network-observations';
import { safeRevision } from './benchmark-repeatability';
import { TopologyObservationBadge } from './benchmark-topology-observation';
import { RawRunDownload } from './benchmark-export-controls';
import { useId, useRef, useState } from 'react';
import { ArrowDown, Check, ChevronDown, ChevronRight, Copy, GitBranch, Layers3, Server, ShieldCheck, X } from 'lucide-react';
import { useI18n } from './i18n';
import type { Run } from './benchmark';
import { Table } from './ui';
import { ReplicationTrace } from './benchmark-replication-trace';

export interface RegionTopology {
  id:string; role:string;
  gateways: {id:string; ready:boolean;address?:string;route_revision?:number|string;routing_revision?:number|string;read_routes?:number;write_routes?:number;issue?:string}[];
  partitions:{id:number; group_id:string; leader:string; observed_term?:string;membership_config_index?:string;membership_term?:string;membership_confirmed?:boolean;membership_joint?:boolean;membership_matches?:boolean;replicas:{id:string; ready?:boolean; role?:string;address?:string;peer_id?:string}[]}[];
  replication_proxy_count?:number;
}
export interface BenchmarkTopology {
  ready:boolean; revision:number|string; partition_count:number; routing_mode?:'fixed'|'virtual_buckets'; routing_revision?:number|string;
  regions:RegionTopology[]; replication_targets?:string[]; error?:string;
}
export interface Distribution {
  attempted:number; p50_ms:number; p95_ms:number; p99_ms:number;
}
export interface ReplicationResult extends Distribution {
  region:string; delivered:number; mismatches:number; timeouts:number; cancelled?:number;
}
export interface WriteAck extends Distribution {
  success:number; errors:number; cancelled?:number;
}
export type Shape={regions:number;partitions:number;replicas:number;gateways:number};
const defaultShape:Shape={regions:2,partitions:2,replicas:1,gateways:1};
export const validShape=(s:Shape)=>[1,2,3,4].includes(s.regions)&&[1,2,4].includes(s.partitions)&&[1,3].includes(s.replicas)&&[1,2].includes(s.gateways)&&s.regions*s.partitions*s.replicas<=12;
export const topologyCommand=(s:Shape)=>`python3 scripts/profile-topology.py up --regions ${s.regions} --partitions ${s.partitions} --replicas ${s.replicas} --gateways ${s.gateways}`;
const fmt=(locale:string,n:number,d=0)=>n.toLocaleString(locale,{minimumFractionDigits:d,maximumFractionDigits:d});
const roleName=(role:string,t:(en:string,ru:string)=>string)=>role==='master'?'Master':role==='slave'?'Slave':t('Unknown','Неизвестно');
const countNodes=(r:RegionTopology)=>new Set(r.partitions.flatMap(p=>p.replicas.map(rep=>rep.id))).size;
export function replicationFactor(region:RegionTopology) {
  const values=region.partitions.map(p=>p.replicas.length);
  if(!values.length)return '—';
  const low=Math.min(...values),high=Math.max(...values);
  return low===high?String(low):`${low}–${high}`;
}
const regionCounts=(r:RegionTopology,t:(en:string,ru:string)=>string)=>`${r.gateways.length} GW · ${r.partitions.length} ${t('sh.','ш.')} · RF${replicationFactor(r)}`;
// Only offer cloning the *counts* of a uniform live topology that the
// bounded fixture can reproduce. This does not clone membership IDs or data.
export function liveShape(topology?:BenchmarkTopology):Shape|undefined {
  const regions=topology?.regions??[];
  const first=regions[0];
  const shard=first?.partitions[0];
  if(!first||!shard||topology?.routing_mode==='virtual_buckets'||topology?.partition_count!==first.partitions.length)return undefined;
  const shape={regions:regions.length,partitions:first.partitions.length,replicas:shard.replicas.length,gateways:first.gateways.length};
  if(!validShape(shape)||regions.filter(r=>r.role==='master').length!==1)return undefined;
  if(!regions.every(r=>(r.role==='master'||r.role==='slave')&&
    r.gateways.length===shape.gateways&&r.partitions.length===shape.partitions&&
    r.partitions.every(p=>p.replicas.length===shape.replicas&&p.replicas.every(rep=>rep.role===undefined||rep.role==='leader'||rep.role==='follower'))&&
    countNodes(r)===shape.partitions*shape.replicas))return undefined;
  return shape;
}
const shapePresets:readonly {id:string;shape:Shape;en:string;ru:string}[]=[
  {id:'local',shape:{regions:1,partitions:1,replicas:3,gateways:1},en:'Local Raft',ru:'Локальный Raft'},
  {id:'replication',shape:{regions:3,partitions:2,replicas:1,gateways:2},en:'3-region replication',ru:'Репликация 3 регионов'},
  {id:'redundant',shape:{regions:2,partitions:2,replicas:3,gateways:1},en:'2-region quorum',ru:'Кворум 2 регионов'},
];
const sameShape=(a:Shape,b:Shape)=>a.regions===b.regions&&a.partitions===b.partitions&&a.replicas===b.replicas&&a.gateways===b.gateways;

export function TopologyBlueprint({shape}:{shape:Shape}) {
  const {t}=useI18n();
  const valid=validShape(shape);
  const quorum=Math.floor(shape.replicas/2)+1;
  return <section className="topology-blueprint" aria-label={t('Undeployed topology preview','Предпросмотр ещё не развёрнутой топологии')}>
    <header><span><GitBranch size={16} aria-hidden="true"/><b>{t('Deployment preview','Предпросмотр развёртывания')}</b></span><small>{t('Not deployed','Не развёрнуто')}</small></header>
    {valid&&<div className="blueprint-regions">
      {Array.from({length:shape.regions},(_,index)=><article key={index} className="blueprint-region" data-master={index===0}>
        <div className="blueprint-region-title"><b>region-{String.fromCharCode(97+index)}</b><small>{index===0?'Master':'Slave'}</small></div>
        {index>0&&<div className="blueprint-replication"><ArrowDown size={13} aria-hidden="true"/>{t('Async from master','Асинхронно от master')}</div>}
        <div className="blueprint-gateways" aria-label={shape.gateways+' Gateway'}>{Array.from({length:shape.gateways},(_,gw)=><span key={gw}><Server size={13} aria-hidden="true"/>GW {gw+1}</span>)}</div>
        <div className="blueprint-shards">{Array.from({length:shape.partitions},(_,shard)=><div key={shard} className="blueprint-shard" aria-label={t('Shard ','Шард ')+shard+': '+shape.replicas+' '+t('planned replicas','планируемых реплик')}><small>{t('Shard','Шард')} {shard}</small><div aria-hidden="true">{Array.from({length:shape.replicas},(_,rp)=><i key={rp}/>)}</div></div>)}</div>
      </article>)}
    </div>}
    <div className="blueprint-summary">
      <span>{t('Raft majority','Большинство Raft')} <b>{quorum}/{shape.replicas}</b></span>
      <span>{t('Replica failures tolerated per shard','Допустимый отказ реплик в шарде')} <b>{shape.replicas-quorum}</b></span>
      <span>{t('Replication directions','Направлений репликации')} <b>{shape.regions-1}</b></span>
    </div>
  </section>;
}
export function TopologySetup({active,topology}:{active:boolean;topology?:BenchmarkTopology}) {
  const {t}=useI18n();
  const [shape,setShape]=useState<Shape>(defaultShape);
  const [copied,setCopied]=useState(false);
  const [colima,setColima]=useState(false);
  const fields=[
    {key:'regions',title:t('Regions','Регионы'),options:[1,2,3,4]},
    {key:'partitions',title:t('Shards / region','Шарды / регион'),options:[1,2,4]},
    {key:'replicas',title:t('Replicas / shard','Реплики / шард'),options:[1,3]},
    {key:'gateways',title:t('Gateways / region','Gateway / регион'),options:[1,2]},
  ] as const;
  const command=topologyCommand(shape)+(colima?' --context colima':'');
  const valid=validShape(shape);
  const live=liveShape(topology);
  const applyShape=(next:Shape)=>{setCopied(false);setShape(next);};
  return <section className="topology-setup">
    <header className="topology-setup-head"><span><GitBranch size={16} aria-hidden="true"/>{t('Deploy a different topology','Развернуть другую топологию')}</span><small>{t('Draft · cold start','Черновик · холодный старт')}</small></header>
    <div className="topology-setup-body">
      <div className="blueprint-presets" role="group" aria-label={t('Topology draft presets','Пресеты черновика топологии')}>{shapePresets.map(preset=><button type="button" key={preset.id} aria-pressed={sameShape(shape,preset.shape)} disabled={active} onClick={()=>applyShape(preset.shape)}>{t(preset.en,preset.ru)}</button>)}{live&&<button type="button" disabled={active} onClick={()=>applyShape(live)}>{t('Use live counts','Взять текущие количества')}</button>}</div>
      <div className="topology-setup-fields">{fields.map(f=><label key={f.key}>{f.title}<select aria-label={f.title} disabled={active} value={shape[f.key]} onChange={event=>{setCopied(false);setShape(s=>({...s,[f.key]:Number(event.target.value)}));}}>{f.options.map(n=><option key={n}>{n}</option>)}</select></label>)}</div>
      <label className="topology-context">{t('Docker context','Контекст Docker')}<select aria-label={t('Docker context','Контекст Docker')} value={colima?'colima':'active'} disabled={active} onChange={event=>{setCopied(false);setColima(event.target.value==='colima');}}><option value="active">{t('Active Docker context','Активный контекст Docker')}</option><option value="colima">Colima (Mac)</option></select></label>
      <p className="topology-budget" data-invalid={!valid}>{shape.regions*shape.partitions*shape.replicas} / 12 Storage Nodes · {shape.regions*shape.gateways} Gateway{shape.replicas===1?' · RF1 ('+t('no redundancy','без отказоустойчивости')+')':' · RF3'}</p>
      <TopologyBlueprint shape={shape}/>
      {!valid?<p role="alert">{t('Select a smaller topology for this local demo.','Выберите конфигурацию с меньшим числом Storage Nodes.')}</p>:<>
        <p>{t('Run from the repository root on the Docker host. This starts an isolated stand; the existing :4088 demo and other projects remain unchanged. Configuration applies at startup, not to a running cluster.','Запустите из корня репозитория на машине с Docker. Поднимется отдельный стенд; текущий :4088 и другие проекты останутся нетронутыми. Конфигурация применяется при запуске, не на работающем кластере.')}</p>
        <div className="topology-command"><code>{command}</code><button type="button" disabled={active} onClick={()=>{void navigator.clipboard.writeText(command).then(()=>setCopied(true),()=>setCopied(false));}}>{copied?<Check size={15}/>:<Copy size={15}/>} {copied?t('Copied','Скопировано'):t('Copy','Копировать')}</button></div>
        <p>{t('Open the isolated stand after its readiness check. To change it, stop that stand first.','Откройте отдельный стенд после проверки готовности. Перед изменением конфигурации остановите именно этот стенд.')}{' '}<a href="http://127.0.0.1:4089/benchmark" target="_blank" rel="noreferrer">localhost:4089/benchmark</a></p>
        <code>python3 scripts/profile-topology.py down{colima?' --context colima':''}</code>
      </>}
      <p className="topology-scope-note">{t('The browser cannot directly control Docker. Intra-Raft link delays are not emulated. Read comparisons use the first master Gateway; additional Gateways are real instances, not a load-balanced pool.','Браузер не управляет Docker напрямую. Задержка внутри Raft не эмулируется. Чтения идут через первый Gateway master; дополнительные Gateway реальны, но не объединены здесь в балансируемый пул.')}</p>
    </div>
  </section>;
}
function gatewayIssue(issue:string|undefined,t:(en:string,ru:string)=>string):string|undefined {
  if(!issue)return undefined;
  return ({
    routes_unavailable:t('Route map unavailable','Карта маршрутов недоступна'),
    route_region_mismatch:t('Region or master differs','Регион или master не совпадает'),
    route_revision_mismatch:t('Catalog / routing revision differs','Ревизия каталога / маршрутов не совпадает'),
    route_count_mismatch:t('Route map is incomplete','Карта маршрутов неполная'),
    read_leader_mismatch:t('Read leader differs from CP','Лидер чтения не совпадает с CP'),
    write_leader_mismatch:t('Write leader differs from CP','Лидер записи не совпадает с CP'),
  } as Record<string,string>)[issue]??issue;
}
function RegionRoutingEvidence({region}:{region:RegionTopology}) {
  const {t}=useI18n();
  const hasEvidence=region.gateways.some(g=>g.route_revision!==undefined||g.issue)||region.partitions.some(p=>p.membership_confirmed!==undefined);
  if(!hasEvidence)return null;
  const revision=(value:number|string|undefined)=>safeRevision(value)??'—';
  return <details className="topology-region-evidence"><summary>{t('Observed routes and membership','Наблюдаемые маршруты и состав')}</summary>
    {region.gateways.map(g=><div key={g.id} className="topology-gateway-evidence"><b>{g.id}</b><small>{g.address??'—'} · CP rev {revision(g.route_revision)} · {t('routing rev','рев. маршрутов')} {revision(g.routing_revision)}</small><span>{t('Read / write map entries','Записи чтения / записи')}: {g.read_routes??'—'} / {g.write_routes??'—'}{g.issue&&<small className="amber">{gatewayIssue(g.issue,t)}</small>}</span></div>)}
    {region.partitions.map(p=><div key={p.group_id} className="topology-group-evidence"><b>P{p.id} · {p.group_id}</b>
      <small>{t('Observed term','Терм')} {p.observed_term??'—'} · {t('Membership config index','Индекс состава')} {p.membership_config_index??'—'} · {p.membership_confirmed===true?t('confirmed','подтверждён'):t('not confirmed','не подтверждён')}{p.membership_joint?' · joint':''}{p.membership_matches===false?' · '+t('assignment differs','состав отличается'):''}</small>
      {p.replicas.map(rep=><small key={rep.id}>{rep.id} · {rep.role??'—'} · Peer {rep.peer_id??'—'} · {rep.address??'—'}</small>)}
    </div>)}
  </details>;
}
export function ClusterDiagram({topology,delays,change,disabled=false,frozen=false,replicationResults=[],motion=true,nativeStress=false}:{topology?:BenchmarkTopology;frozen?:boolean;delays:Record<string,number>;change:(target:string,value:number)=>void;disabled?:boolean;replicationResults?:ReplicationResult[];motion?:boolean;nativeStress?:boolean}) {
  const {t,locale}=useI18n();
  const [collapsed,setCollapsed]=useState<Record<string,boolean>>({});
  if (!topology||!topology.regions?.length) return <div className="topology-placeholder" role="status">{t('Waiting for live Control Plane topology…','Ожидание реальной топологии Control Plane…')}{topology?.error&&<small>{topology.error}</small>}</div>;
  const master=topology.regions.find(r=>r.role==='master');
  const followers=topology.regions.filter(r=>r!==master);
  const regionCard=(r:RegionTopology)=><article key={r.id} className={`topology-region ${r.role==='master'?'master':'slave'}`} data-region={r.id}>
    <button className="topology-region-toggle" type="button" aria-expanded={!collapsed[r.id]} onClick={()=>setCollapsed(v=>({...v,[r.id]:!v[r.id]}))}>
      <span>{collapsed[r.id]?<ChevronRight size={14} aria-hidden="true"/>:<ChevronDown size={14} aria-hidden="true"/>}<strong>{r.id}</strong><i>{roleName(r.role,t)}</i></span>
      <small>{regionCounts(r,t)}</small>
    </button>
    {!collapsed[r.id]&&<>
    <div className="topology-gateways"><small>Gateway</small>{r.gateways.map((g,i)=><span key={g.id} data-ready={g.ready} title={g.ready?t('Ready','Готов'):gatewayIssue(g.issue,t)??t('Not ready','Не готов')}><Server size={13} aria-hidden="true"/>{g.id}{g.read_routes!==undefined&&g.write_routes!==undefined&&<small className="topology-route-count" title={t('Read / write route map entries','Записи карты чтения / записи')}>{g.read_routes}/{g.write_routes}</small>}{!nativeStress&&r===master&&i===0?<em title={t('Read benchmark gateway','Gateway теста чтений')}>{t('Read','Чтение')}</em>:null}</span>)}</div>
    <div className="topology-shards">{r.partitions.map(p=><div key={p.group_id} className="topology-shard"><small>{t('Shard','Шард')} {p.id}{p.observed_term!==undefined&&<span className="topology-term">T{p.observed_term}</span>}{p.membership_confirmed===false&&<span className="amber" title={t('Membership not confirmed','Состав не подтверждён')}>!</span>}</small><div>{p.replicas.map(rep=><span key={rep.id} className={rep.id===p.leader?'leader':'follower'} data-ready={rep.ready} title={rep.id+' · '+(rep.role??(rep.id===p.leader?'leader':'replica'))+' · '+(rep.ready?t('Ready','Готов'):t('Not ready','Не готов'))}>{rep.id===p.leader?'L':rep.role==='learner'?'N':rep.role==='outgoing_voter'?'O':rep.role==='unknown'?'?':'R'}<span className="topology-replica-id">{rep.id}</span></span>)}</div></div>)}</div>
    <RegionRoutingEvidence region={r}/><footer>{r.partitions.length} {t('shards','шард.')} · {countNodes(r)} {t('nodes','узлов')} · RF{replicationFactor(r)}</footer></>}
  </article>;
  return <section className="bench-topology" aria-label={t('Actual cluster topology','Фактическая топология кластера')}>
    <div className="topology-title"><span><ShieldCheck size={15} aria-hidden="true"/>{frozen?t('Topology at run start','Топология на старте прогона'):t('Control Plane topology','Топология Control Plane')}</span><small>{topology.ready?(frozen?t('Ready at start','Готова на старте'):t('Ready','Готова')):t('Not ready','Не готова')} · rev {safeRevision(topology.revision)??t('see source','см. JSON')}{topology.routing_mode&&` · ${topology.routing_mode==='fixed'?t('Fixed','Fixed'):t('Virtual buckets','Virtual buckets')}`}{topology.routing_revision!==undefined&&` rev ${safeRevision(topology.routing_revision)??t('see source','см. JSON')}`} · {topology.partition_count} {t('shards','шард.')}</small></div>
    {topology.error&&<p role="alert">{topology.error}</p>}
    {master?regionCard(master):null}
    {followers.length>0&&<div className="topology-slaves" style={{gridTemplateColumns:`repeat(${followers.length}, minmax(0,1fr))`}}>{followers.map(r=>{
      const target=topology.replication_targets?.includes(r.id)??false;
      const result=replicationResults.find(v=>v.region===r.id);
      const delay=delays[r.id]??0;
      return <div className="topology-replication-branch" key={r.id}>
        <div className="topology-replication-link" data-observed={!!result&&result.delivered>0}><span className="replication-arrow" aria-hidden="true"><ArrowDown size={17}/>{result&&result.delivered>0&&motion&&<i className="replication-dot"/>}</span><label>{t('Replication RTT','RTT репликации')}<span><input aria-label={t('Replication RTT to ','RTT репликации в ')+r.id} type="number" min={0} max={200} step={1} value={Number.isNaN(delay)?'':delay} disabled={disabled||!target||nativeStress} onChange={e=>change(r.id,e.target.valueAsNumber)}/> {t('ms','мс')}</span></label>{result&&<small>{fmt(locale,result.delivered)} / {fmt(locale,result.attempted)} {t('delivered','доставлено')}</small>}</div>
        {regionCard(r)}
      </div>;})}</div>}
    <div className="topology-legend"><span><i className="legend-leader"/> Leader</span><span><i className="legend-replica"/> Replica</span>{followers.length>0&&<span>{t('Async replication · added RTT, not lag','Асинхронная репликация · заданный RTT, не отставание')}</span>}</div>
  </section>;
}
export function CacheTopologyBlock({topology,delays,change,disabled=false,frozen=false,motion=true,replicationResults=[],nativeStress=false}:{topology?:BenchmarkTopology;frozen?:boolean;delays:Record<string,number>;change:(next:Record<string,number>)=>void;disabled?:boolean;motion?:boolean;replicationResults?:ReplicationResult[];nativeStress?:boolean}) {
  const {t,locale}=useI18n();
  const dialog=useRef<HTMLDialogElement>(null);
  const trigger=useRef<HTMLButtonElement>(null);
  const [opened,setOpened]=useState(false);
  const id=useId();
  const regions=topology?.regions??[];
  const targets=topology?.replication_targets??[];
  const totalGateway=regions.reduce((n,r)=>n+r.gateways.length,0);
  const same=targets.length?targets.every(r=>(delays[r]??0)===(delays[targets[0]!]??0)):false;
  const preset=same&&[0,40,120].includes(delays[targets[0]!]??0)?String(delays[targets[0]!]??0):'custom';
  const ready=topology?.ready;
  const setPreset=(value:number)=>change(Object.fromEntries(targets.map(r=>[r,value])));
  return <>
    <button type="button" ref={trigger} className="benchmark-net-node net-cache cache-node-button" aria-haspopup="dialog" aria-expanded={opened} aria-controls={id} onClick={()=>{dialog.current?.showModal();setOpened(true);}}>
      <span className="cache-node-title"><Layers3 size={20} aria-hidden="true"/><strong>OraCache</strong><ChevronRight size={16} className="cache-node-chevron" aria-hidden="true"/></span>
      {regions.length>0?<><span className="cache-node-meta"><i data-ready={ready}/>{ready?(frozen?t('Ready at start','Готов на старте'):t('Ready','Готов')):t('Not ready','Не готов')} · {regions.length} {t('reg.','рег.')} · {totalGateway} GW</span>
      <span className="cache-node-regions">{regions.map(r=><span className="cache-node-region" key={r.id}>
        <span><b>{r.id}</b><em data-role={r.role}>{roleName(r.role,t)}</em></span>
        <small>{regionCounts(r,t)}{targets.includes(r.id)&&` · +${Number.isFinite(delays[r.id]??0)?fmt(locale,delays[r.id]??0):'—'} ${t('ms','мс')}`}</small>
      </span>)}</span></>:<small>{t('Topology not available yet','Топология пока недоступна')}</small>}
      <span className="cache-node-action">{t('Topology & settings','Топология и настройки')}<ChevronRight size={13} aria-hidden="true"/></span>
    </button>
    <dialog className="cache-topology-dialog" id={id} ref={dialog} aria-labelledby={id+'-title'} onClose={()=>{setOpened(false);trigger.current?.focus();}} onClick={e=>{if(e.target===dialog.current)dialog.current?.close();}}>
      <div className="cache-dialog-inner">
        <header className="cache-dialog-header"><div><span className="cache-dialog-mark"><Layers3 size={22} aria-hidden="true"/></span><div><h2 id={id+'-title'}>OraCache <span>{t('Topology','Топология')}</span></h2><p>{frozen?t('Run-start snapshot · Control Plane','Снимок на старте прогона · Control Plane'):t('Actual cluster · Control Plane','Фактический кластер · Control Plane')}{regions.length>0?` · rev ${safeRevision(topology?.revision)??t('see source','см. JSON')}`:''}</p></div></div><button type="button" className="cache-dialog-close" aria-label={t('Close topology','Закрыть топологию')} onClick={()=>dialog.current?.close()}><X size={20} aria-hidden="true"/></button></header>
        <div className="cache-dialog-content">
          {regions.length>0&&<div className="cache-dialog-stats"><span><strong>{regions.length}</strong>{t('Regions','Регионов')}</span><span><strong>{topology?.partition_count}</strong>{t('Shards / region','Шардов / регион')}</span><span><strong>{totalGateway}</strong>Gateway</span><span><strong>{regions.reduce((sum,r)=>sum+countNodes(r),0)}</strong>Storage Node</span></div>}
          {nativeStress&&<p className="benchmark-note">{t('Native stress uses direct Gateway RPC without injected delay.','Нативная нагрузка использует прямые RPC Gateway без добавленной задержки.')}</p>}
          {targets.length>0&&!nativeStress&&<div className="cache-repl-settings"><div><strong>{t('Replication RTT','RTT репликации')}</strong><small>{frozen?t('Applied during this run','Зафиксировано для текущего прогона'):disabled?t('Settings locked','Настройки заблокированы'):t('Next run · enter each slave delay below','Следующий прогон · задайте RTT каждого slave ниже')}</small></div><label>{t('Replication profile','Профиль репликации')}<select aria-label={t('Replication profile','Профиль репликации')} value={preset} disabled={disabled} onChange={e=>{if(e.target.value!=='custom')setPreset(Number(e.target.value));}}><option value="0">{t('Local · 0 ms','Локальный · 0 мс')}</option><option value="40">{t('Regional · 40 ms','Региональный · 40 мс')}</option><option value="120">{t('Cross-region · 120 ms','Межрегиональный · 120 мс')}</option><option value="custom" disabled>{t('Custom links','Свои задержки')}</option></select></label></div>}
          <ClusterDiagram topology={topology} delays={delays} change={(target,value)=>change({...delays,[target]:value})} disabled={disabled} frozen={frozen} motion={motion} replicationResults={replicationResults} nativeStress={nativeStress}/>
          <TopologySetup active={disabled} topology={topology}/>
        </div>
      </div>
    </dialog>
  </>;
}

export function ReplicationMonitor({run,network,starting=false,detailsOnly=false}:{run?:Run;network?:React.ReactNode;starting?:boolean;detailsOnly?:boolean}) {
  const {t,locale}=useI18n();
  const [percentile,setPercentile]=useState<'p50_ms'|'p95_ms'|'p99_ms'>('p50_ms');
  const results=run?.replication_results??[];
  const ack=run?.write_ack;
  const plan=run?.replication_plan;
  const used=run?.settings.scenario==='replication';
  const progress=used&&run.total?Math.min(100,run.completed*100/run.total):0;
  const status=starting?t('Starting…','Запуск…'):run?.state==='running'&&run.cancel_requested?t('Stopping…','Остановка…'):run?.state==='cancelled'?t('Run stopped','Прогон остановлен'):run?.state==='running'&&run.phase==='preparing_replication'?t('Preparing topology','Подготовка топологии'):run?.state==='running'&&run.phase==='connecting_gateways'?t('Connecting gateways','Подключение к Gateway'):run?.state==='running'?t('Measuring','Идёт измерение'):run?.state==='done'?t('Comparison complete','Сравнение завершено'):run?.state==='error'?t('Comparison failed','Ошибка сравнения'):t('Ready','Готово');
  const max=Math.max(1,...results.filter(r=>r.delivered>0).map(r=>r[percentile]));
  const measured=(n:number,v:number)=>n>0?fmt(locale,v,2):'—';
  return <section className={detailsOnly?"cockpit-advanced-instrument":"bench-instrument"} aria-label={t('Regional replication telemetry','Телеметрия репликации')}>
    {!detailsOnly&&<header className="instrument-header"><div><h2>{t('Replication telemetry','Телеметрия репликации')}</h2><span role="status" className="instrument-status">{status}</span></div><div className="instrument-progress"><strong>{fmt(locale,progress)}%</strong><progress value={progress} max="100" aria-label={t('Experiment progress','Прогресс эксперимента')}/></div></header>}
    <div className={detailsOnly?"cockpit-ack-detail":"instrument-live-row"}>{!detailsOnly&&network}<aside className="replication-ack">
      <small>{t('Master write ACK','Подтверждение записи master')}</small><strong>{ack?measured(ack.success,ack.p95_ms):'—'} <span>{t('ms','мс')} p95</span></strong>
      <dl><dt>{t('Confirmed','Подтверждено')}</dt><dd>{ack?`${fmt(locale,ack.success)} / ${fmt(locale,ack.attempted)}`:'—'}</dd><dt>{t('Errors','Ошибки')}</dt><dd>{ack?fmt(locale,ack.errors):'—'}</dd>{!!ack?.cancelled&&<><dt>{t('Cancelled','Прервано')}</dt><dd>{ack.cancelled}</dd></>}<dt>p50</dt><dd>{ack?measured(ack.success,ack.p50_ms):'—'} {t('ms','мс')}</dd><dt>p99</dt><dd>{ack?measured(ack.success,ack.p99_ms):'—'} {t('ms','мс')}</dd></dl>{plan&&<div className="replication-connect-fact"><span>{t('gRPC connection setup','Подключение gRPC')}</span><strong>{plan.connect_ms===undefined?'—':fmt(locale,plan.connect_ms,2)+' '+t('ms','мс')}</strong><small>{t('Before the timed writes','До измеряемых записей')}</small></div>}
    </aside></div>
    <div className="replication-measurements">{run?.topology&&<small className="replication-topology-snapshot">{t('Measured topology','Топология замера')}: {run.topology.regions.length} {t('regions','регионов')} · {run.topology.partition_count} {t('shards per region','шардов/регион')} · rev {safeRevision(run.topology.revision)??t('see source','см. JSON')} <TopologyObservationBadge run={run}/> <NetworkObservationBadge run={run}/></small>}<div className="replication-chart-heading"><h3>{t('Observed delivery after master ACK','Наблюдаемая доставка после ACK master')}</h3><div className="instrument-options" role="group" aria-label={t('Lag percentile','Перцентиль задержки доставки')}>{(['p50_ms','p95_ms','p99_ms'] as const).map(p=><button key={p} type="button" aria-pressed={p===percentile} onClick={()=>setPercentile(p)}>{p.slice(0,3)}</button>)}</div></div>
      {!results.length?<p className="plot-caption">{t('No completed replication observations yet.','Пока нет завершённых измерений репликации.')}</p>:results.map(r=><div className="replication-chart-row" key={r.region}><b>{r.region}<small className="replication-measured-rtt">{t('Run RTT','RTT прогона')} +{fmt(locale,run?.settings.network?.replication_rtt_ms?.[r.region]??0)} {t('ms','мс')}</small></b><div className="replication-chart-track" aria-hidden="true">{r.delivered>0&&<div style={{transform:`scaleX(${Math.min(1,r[percentile]/max)})`}}/>}</div><strong>{measured(r.delivered,r[percentile])} {t('ms','мс')}</strong><small>{fmt(locale,r.delivered)}/{fmt(locale,r.attempted)} {t('delivered','доставлено')}</small></div>)}
      <p className="plot-caption">{results.some(r=>r.delivered>0)&&<>{percentile.slice(0,3)+t('. Scale: 0–','. Шкала: 0–')}{fmt(locale,max,1)} {t('ms.','мс.')} </>}{t('A strictly local slave read observes the value; this is not network RTT.','Значение проверяется локальным чтением slave; это не сетевая RTT.')}{plan&&' '+t(`Poll interval ${plan.poll_interval_ms} ms; deadline ${plan.slave_deadline_ms} ms per slave.`,`Интервал опроса ${plan.poll_interval_ms} мс; таймаут ${plan.slave_deadline_ms} мс на slave.`)}{results.some(r=>r.delivered>0&&r.delivered<20)&&' '+t('Small sample: p95 and p99 describe near-maximum observed values.','Малая выборка: p95 и p99 характеризуют почти максимальные наблюдения.')}</p>
    </div>
    {!!run?.write_observations?.length&&<ReplicationTrace run={run}/>}
    <details className="bench-disclosure replication-detail"><summary><span>{t('Exact replication measurements','Точные измерения репликации')}</span></summary>
      <Table heads={[t('Region','Регион'),t('Attempted','Записей'),t('Delivered','Доставлено'),t('Mismatches','Расхождения'),t('Timeouts','Таймауты'),t('Cancelled','Прервано'),'p50 '+t('ms','мс'),'p95 '+t('ms','мс'),'p99 '+t('ms','мс')]}>
        {results.map(r=><tr key={r.region}><th scope="row">{r.region}</th><td>{r.attempted}</td><td>{r.delivered}</td><td>{r.mismatches}</td><td>{r.timeouts}</td><td>{r.cancelled??0}</td><td>{measured(r.delivered,r.p50_ms)}</td><td>{measured(r.delivered,r.p95_ms)}</td><td>{measured(r.delivered,r.p99_ms)}</td></tr>)}
      </Table>
      {used&&<div className="bench-export"><RawRunDownload run={run}/></div>}
    </details>
  </section>;
}
