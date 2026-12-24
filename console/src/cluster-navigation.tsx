import { useState } from 'react';
import { ArrowDownRight, ArrowLeft, ArrowRight, Check, CircleHelp, Clock3, FilterX, Layers3, Search, X } from 'lucide-react';
import { freshControl, type Assignment, type Membership, type Region, type RouteView, type Snapshot } from './api';
import { useI18n, type Translate } from './i18n';
import { Badge, clock, Panel } from './ui';
import './cluster-navigation.css';

export function groupMembers(snapshot: Snapshot | undefined, group: Assignment): Membership | undefined {
  return snapshot?.config?.memberships?.find(item=>item.region===group.region&&
    (item.partition_id??0)===(group.partition_id??0)&&(!group.group_id||item.group_id===group.group_id));
}

// This classifies an observed routing map, never a successful client RPC.
const routeStates = ['local','forwarded','read_only','missing','unobserved','stale'] as const;
export type RouteState=typeof routeStates[number];
export function routeMapStatus(snapshot:Snapshot|undefined,region:string):'current'|'stale'|'unobserved'|'unverified' {
  const route=snapshot?.routes?.[region];
  if(!route)return 'unobserved';
  if(!freshControl(snapshot)||route.local_region!==region||route.revision===0)return 'stale';
  if(snapshot?.config?.revision===undefined)return 'unverified';
  return String(route.revision)===String(snapshot.config.revision)?'current':'stale';
}
function reportedLeaderDisagrees(snapshot:Snapshot|undefined,target:{NodeID:string;Region:string},partition:number,write:boolean):boolean {
  const group=snapshot?.config?.partitions?.find(g=>g.region===target.Region&&(g.partition_id??0)===partition);
  return !!group&&(!!group.leader_node_id&&group.leader_node_id!==target.NodeID||(write?group.writable!==true:group.readable!==true));
}
// Catalog entries may include prepared/retired groups in dynamic sharding.
// This describes the observed map, not end-to-end availability or bucket coverage.
export function routeMapInconsistent(snapshot:Snapshot|undefined,route:RouteView,write:boolean):boolean {
  const entries=Object.entries((write?route.write_routes:route.read_routes)??{});
  return entries.some(([partition,target])=>!target.NodeID||!target.Region||(write&&target.Region!==route.master_region)||reportedLeaderDisagrees(snapshot,target,Number(partition),write));
}
export function routeState(snapshot:Snapshot|undefined,group:Assignment):RouteState {
  const status=routeMapStatus(snapshot,group.region);
  if(status==='unobserved')return snapshot?.config&&!freshControl(snapshot)?'stale':'unobserved';
  if(status!=='current')return 'stale';
  const route=snapshot!.routes![group.region]!;
  // Proto3 omits a scalar zero; there is a known assignment here, so P0 is valid.
  const partition=group.partition_id??0;
  const read=route.read_routes?.[partition],write=route.write_routes?.[partition];
  if(!read?.NodeID)return 'missing';
  if(!read.Region||reportedLeaderDisagrees(snapshot,read,partition,false))return 'stale';
  const remote=read.Region!==group.region;
  if(!remote&&(group.readable!==true||(group.leader_node_id&&group.leader_node_id!==read.NodeID)))return 'stale';
  if(write?.NodeID&&write.Region===route.master_region&&reportedLeaderDisagrees(snapshot,write,partition,true))return 'stale';
  if(remote)return 'forwarded';
  if(!write?.NodeID||!route.master_region||write.Region!==route.master_region||
    (group.region===route.master_region&&group.writable!==true))return 'read_only';
  return 'local';
}
const routeName=(state:RouteState,t:Translate)=>({
  local:t('Local read + write route','Локальное чтение + маршрут записи'),
  forwarded:t('Remote read route','Удалённый маршрут чтения'),
  read_only:t('Write route unavailable','Маршрут записи недоступен'),
  missing:t('No read route','Нет маршрута чтения'),
  unobserved:t('Gateway not observed','Нет наблюдения Gateway'),
  stale:t('Stale or inconsistent route','Устаревший / несогласованный маршрут'),
})[state];
const routeShort=(state:RouteState,t:Translate)=>({
  local:t('Local','Локально'),forwarded:t('Remote read','Удалённое чтение'),read_only:t('No write','Нет записи'),
  missing:t('No read','Нет чтения'),unobserved:t('Unobserved','Не наблюдается'),stale:t('Stale','Устарело')
})[state];
const routeIcon={local:Check,forwarded:ArrowDownRight,read_only:Clock3,missing:X,unobserved:CircleHelp,stale:Clock3};
const routeTone={local:'good',forwarded:'warn',read_only:'warn',missing:'bad',unobserved:'neutral',stale:'warn'};
export function RouteStateBadge({snapshot,group}:{snapshot?:Snapshot;group:Assignment}) {
  const {t}=useI18n();
  const state=routeState(snapshot,group);
  return <Badge label={routeName(state,t)} tone={routeTone[state]}/>;
}

type MembershipFilter='confirmed'|'unconfirmed'|'learner';
type FilterMode='route'|'membership';
export interface GroupQuery {region:string;partition:string;query:string;state:string}
export function readGroupQuery(params:URLSearchParams,mode:FilterMode):GroupQuery {
  const state=params.get('state')??'';
  const allowed:readonly string[]=mode==='route'?routeStates:['confirmed','unconfirmed','learner'];
  const partition=params.get('partition')??'';
  return {region:params.get('region')??'',partition:/^\d+$/.test(partition)&&Number.isSafeInteger(Number(partition))?String(Number(partition)):'',query:params.get('q')??'',state:allowed.includes(state)?state:''};
}
export function changeGroupQuery(params:URLSearchParams,change:Partial<GroupQuery>):URLSearchParams {
  const next=new URLSearchParams(params);
  const fields={region:'region',partition:'partition',query:'q',state:'state'} as const;
  for(const key of Object.keys(fields) as (keyof GroupQuery)[]){
    const value=change[key];
    if(value===undefined)continue;
    if(value==='')next.delete(fields[key]); else next.set(fields[key],value);
  }
  return next;
}
export function groupMatches(snapshot:Snapshot|undefined,group:Assignment,query:GroupQuery,mode:FilterMode):boolean {
  if(query.region&&group.region!==query.region)return false;
  if(query.partition&&String(group.partition_id??0)!==query.partition)return false;
  const membership=groupMembers(snapshot,group);
  if(query.state){
    if(mode==='route'&&routeState(snapshot,group)!==query.state)return false;
    if(mode==='membership'){
      const state=query.state as MembershipFilter;
      if(state==='confirmed'&&!(freshControl(snapshot)&&membership?.confirmed))return false;
      if(state==='unconfirmed'&&freshControl(snapshot)&&membership?.confirmed)return false;
      if(state==='learner'&&!membership?.members?.some(member=>member.learner))return false;
    }
  }
  const terms=query.query.trim().toLowerCase().split(/\s+/).filter(Boolean);
  if(!terms.length)return true;
  const ids=new Set([group.leader_node_id??'',...(group.replica_node_ids??[]),...(membership?.members?.map(m=>m.node_id)??[])]);
  const text=[group.region,group.group_id,`P${group.partition_id??0}`,String(group.partition_id??0),...ids,
    ...(membership?.members?.flatMap(m=>[m.peer_id,m.address,m.raft_address])??[]),
    ...(snapshot?.config?.nodes?.filter(n=>n.region===group.region&&ids.has(n.node_id)).flatMap(n=>[n.address,n.zone])??[])
  ].filter(Boolean).join(' ').toLowerCase();
  return terms.every(term=>text.includes(term));
}
export function GroupFilters({snapshot,query,mode,count,total,change,disabled=false}:{snapshot?:Snapshot;query:GroupQuery;mode:FilterMode;count:number;total:number;change:(next:Partial<GroupQuery>,replace?:boolean)=>void;disabled?:boolean}) {
  const {t}=useI18n();
  const all=snapshot?.config?.partitions??[];
  const partitions=[...new Set(all.map(g=>g.partition_id??0))].sort((a,b)=>a-b);
  const regions=snapshot?.config?.regions??[];
  const active=!!(query.region||query.partition||query.query||query.state);
  const states:readonly string[]=mode==='route'?routeStates:['confirmed','unconfirmed','learner'];
  const membershipLabel=(state:string)=>({
    confirmed:t('Confirmed membership','Состав подтверждён'),
    unconfirmed:t('Unconfirmed or stale membership','Состав не подтверждён / устарел'),
    learner:t('Has learner','Есть learner'),
  } as Record<string,string>)[state]??state;
  return <section className="group-filters" aria-label={t('Group filters','Фильтры групп')}>
    <div className="group-filter-fields">
      <label className="group-filter-search"><span>{t('Search groups','Поиск групп')}</span><span className="group-search-box"><Search size={16} aria-hidden="true"/><input type="search" value={query.query} placeholder={t('Node, group, address…','Узел, группа, адрес…')} disabled={disabled} onChange={event=>change({query:event.target.value},true)}/></span></label>
      <label><span>{t('Region','Регион')}</span><select aria-label={mode==='route'?t('Filter by region','Фильтр по региону'):t('Filter nodes by region','Фильтр узлов по региону')} value={query.region} disabled={disabled} onChange={event=>change({region:event.target.value})}><option value="">{t('All regions','Все регионы')}</option>{regions.map(r=><option key={r.region_id}>{r.region_id}</option>)}</select></label>
      <label><span>{t('Partition','Партиция')}</span><select aria-label={t('Filter by partition','Фильтр по партиции')} value={query.partition} disabled={disabled} onChange={event=>change({partition:event.target.value})}><option value="">{t('All partitions','Все партиции')}</option>{partitions.map(p=><option key={p} value={p}>P{p}</option>)}</select></label>
      <label><span>{mode==='route'?t('Route state','Состояние маршрута'):t('Membership','Состав группы')}</span><select aria-label={mode==='route'?t('Filter by route state','Фильтр по состоянию маршрута'):t('Filter by membership','Фильтр по составу')} value={query.state} disabled={disabled} onChange={event=>change({state:event.target.value})}><option value="">{t('All states','Все состояния')}</option>{states.map(state=><option key={state} value={state}>{mode==='route'?routeName(state as RouteState,t):membershipLabel(state)}</option>)}</select></label>
      <button type="button" className="group-clear" disabled={!active||disabled} onClick={()=>change({region:'',partition:'',query:'',state:''})}><FilterX size={15} aria-hidden="true"/>{t('Clear filters','Сбросить фильтры')}</button>
    </div>
    <div className="group-filter-caption"><strong role="status">{count} / {total} {t('groups','групп')}</strong></div>
  </section>;
}

function RegionMatrix({snapshot,region,selected,regionSelected,onPick,onRegion}:{snapshot?:Snapshot;region:Region;selected?:string;regionSelected:boolean;onPick:(partition:number)=>void;onRegion:()=>void}) {
  const {t}=useI18n();
  const groups=(snapshot?.config?.partitions??[]).filter(g=>g.region===region.region_id).sort((a,b)=>(a.partition_id??0)-(b.partition_id??0));
  const [focus,setFocus]=useState<number>();
  const chosen=selected!==undefined&&selected!==''?Number(selected):undefined;
  const tabStop=groups.some(g=>(g.partition_id??0)===focus)?focus:groups.some(g=>(g.partition_id??0)===chosen)?chosen:(groups[0]?.partition_id??0);
  const local=groups.filter(g=>routeState(snapshot,g)==='local').length;
  const readable=groups.filter(g=>g.readable).length;
  return <article className="atlas-region">
    <header><button type="button" className="atlas-region-title" aria-pressed={regionSelected} aria-label={t('Filter region ','Фильтровать регион ')+region.region_id} onClick={onRegion}><b>{region.region_id}</b><Badge label={region.role==='REGION_ROLE_MASTER'?'Master':region.role==='REGION_ROLE_SLAVE'?'Replica':'Unspecified'}/></button><small>{local}/{groups.length} {t('local routes','локальных маршрутов')}</small><small>{readable}/{groups.length} {t('CP readable','CP чтение')}{!freshControl(snapshot)?` · ${t('last snapshot','последний снимок')}`:''}{snapshot?.config?.partition_count!==undefined?` · ${groups.length}/${snapshot.config.partition_count} ${t('reported','сообщено')}`:''}</small></header>
    {groups.length>0?<div className="atlas-cells" role="toolbar" aria-orientation="horizontal" aria-label={t('Partition route selectors for ','Выбор маршрута партиции для ')+region.region_id}>
      {groups.map((group,index)=>{
        const id=group.partition_id??0,state=routeState(snapshot,group),Icon=routeIcon[state];
        const description=`P${id} · ${region.region_id} · ${routeName(state,t)}`;
        return <button type="button" key={group.group_id??id} className="atlas-cell" data-route={state} aria-label={description} title={description} aria-pressed={chosen===id} tabIndex={tabStop===id?0:-1}
          onClick={()=>onPick(id)} onFocus={()=>setFocus(id)} onKeyDown={event=>{
            let next=index;
            if(event.key==='ArrowRight')next=Math.min(groups.length-1,index+1);
            else if(event.key==='ArrowLeft')next=Math.max(0,index-1);
            else if(event.key==='Home')next=0;
            else if(event.key==='End')next=groups.length-1;
            else return;
            event.preventDefault();
            (event.currentTarget.parentElement?.children[next] as HTMLElement|undefined)?.focus();
          }}><span>P{id}</span><Icon size={13} aria-hidden="true"/></button>;
      })}
    </div>:<small className="atlas-empty">{t('No reported assignments','Нет полученных назначений')}</small>}
  </article>;
}

export function ShardAtlas({snapshot,query,pick,selectRegion,selectState}:{snapshot?:Snapshot;query:GroupQuery;pick:(region:string,partition:number)=>void;selectRegion:(region:string)=>void;selectState:(state:RouteState)=>void}) {
  const {t,locale}=useI18n();
  const regions=snapshot?.config?.regions??[];
  if(!regions.length)return null;
  const groups=snapshot?.config?.partitions??[];
  const counts=Object.fromEntries(routeStates.map(state=>[state,groups.filter(g=>routeState(snapshot,g)===state).length])) as Record<RouteState,number>;
  return <Panel className="spaced shard-atlas" title={t('Partition route atlas','Атлас маршрутов партиций')} icon={<Layers3 size={18} aria-hidden="true"/>}
    action={<small>CP · {clock(snapshot?.topology_at,locale)} / {t('Snapshot','Снимок')} · {clock(snapshot?.at,locale)}</small>}>
    <div className="atlas-legend">{routeStates.map(state=>{
      const Icon=routeIcon[state];
      return <button type="button" key={state} className="atlas-state" data-route={state} aria-pressed={query.state===state}
        aria-label={routeName(state,t)+`: ${counts[state]}`} title={routeName(state,t)} onClick={()=>selectState(state)}><Icon size={14} aria-hidden="true"/><b>{counts[state]}</b>{routeShort(state,t)}</button>;
    })}</div>
    <div className="atlas-regions" data-density={regions.every(region=>groups.filter(g=>g.region===region.region_id).length<=12)?'compact':'dense'}>{regions.map(region=><RegionMatrix key={region.region_id} snapshot={snapshot} region={region}
      selected={!query.region||query.region===region.region_id?query.partition:undefined} regionSelected={query.region===region.region_id} onPick={partition=>pick(region.region_id,partition)} onRegion={()=>selectRegion(region.region_id)}/>)}</div>
    <p className="atlas-caption">{t('Observed routes, not request results. Select P# for details · ←/→ to navigate.','Снимок маршрутов, не результат запросов. Выберите P# для деталей · ←/→ навигация.')}</p>
  </Panel>;
}

export function pageWindow<T>(items:readonly T[],requested:number,size:number){
  const limit=Number.isSafeInteger(size)&&size>0?size:20;
  const pages=Math.max(1,Math.ceil(items.length/limit));
  const page=Math.min(pages,Math.max(1,Number.isSafeInteger(requested)?requested:1));
  const first=(page-1)*limit;
  return {pages,page,first:items.length?first+1:0,last:Math.min(items.length,first+limit),items:items.slice(first,first+limit)};
}
export function PaginationBar({total,page,pages,first,last,size,onPage,onSize,label}:{total:number;page:number;pages:number;first:number;last:number;size:number;onPage:(n:number)=>void;onSize:(n:number)=>void;label:string}) {
  const {t}=useI18n();
  return <nav className="group-pagination" aria-label={label}>
    <span role="status">{first}–{last} / {total}</span>
    <label>{t('Per page','На странице')}<select value={size} onChange={event=>onSize(Number(event.target.value))}>{[10,20,50].map(n=><option key={n}>{n}</option>)}</select></label>
    <div><button type="button" disabled={page<=1} aria-label={t('Previous page','Предыдущая страница')} onClick={()=>onPage(page-1)}><ArrowLeft size={16} aria-hidden="true"/></button>
      <span>{page} / {pages}</span>
      <button type="button" disabled={page>=pages} aria-label={t('Next page','Следующая страница')} onClick={()=>onPage(page+1)}><ArrowRight size={16} aria-hidden="true"/></button>
    </div>
  </nav>;
}
