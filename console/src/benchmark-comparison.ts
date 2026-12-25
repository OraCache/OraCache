import type { Run, Result } from './benchmark';
import { modes, phaseLabel } from './benchmark-chart-utils';
import { pgWorkValue } from './benchmark-pgwork';
import { completeEvidence, sameRequestPlan, experimentScenario } from './benchmark-repeatability';
import type { Translate } from './i18n';

const findPhase=(r:Run,m:Result['mode'])=>r.results?.find(item=>item.mode===m);
const latency=(r:Run,m:Result['mode'])=>{const p=findPhase(r,m);return p?.success?p.p95_ms:undefined;};
export type CompareRow={label:string;unit:string;a:number|undefined;b:number|undefined;lower?:boolean};
export function comparisonRows(a:Run,b:Run,t:Translate):CompareRow[] {
  const ms=t('ms','мс');
  if(experimentScenario(a)==='stress'||experimentScenario(b)==='stress')return [];
  if(experimentScenario(a)==='replication') {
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
      {label:`${phaseLabel(mode,t)} · PG SELECT / 100`,unit:ms,a:pgWorkValue(findPhase(a,mode),'execution'),b:pgWorkValue(findPhase(b,mode),'execution'),lower:true},
      {label:`${phaseLabel(mode,t)} · ${t('PG buffers / 100','PG буферы / 100')}`,unit:'',a:pgWorkValue(findPhase(a,mode),'buffers'),b:pgWorkValue(findPhase(b,mode),'buffers'),lower:true},
    ]:[]),
  ]);
}

export function comparableRuns(a:Run,b:Run):boolean {
  return completeEvidence(a)&&completeEvidence(b)&&sameRequestPlan(a,b);
}
export function comparisonDelta(row:CompareRow,comparable:boolean):number|undefined {
  if(!comparable||row.lower===undefined||row.a===undefined||row.b===undefined||!Number.isFinite(row.a)||!Number.isFinite(row.b)||row.b<=0)return undefined;
  return (row.a/row.b-1)*100;
}

export type ComparisonMetric='latency'|'throughput'|'sql';
export interface ComparisonSeries {
  label:string;unit:string;rows:readonly {label:string;a:number|undefined;b:number|undefined}[];
}
const observed=(value:number|undefined):number|undefined=>value!==undefined&&Number.isFinite(value)&&value>=0?value:undefined;

/** The visual summary is always absolute; the precise table retains every
 * metric and controls whether a relative delta is meaningful. */
export function comparisonSeries(a:Run,b:Run,metric:ComparisonMetric,t:Translate):ComparisonSeries {
  const ms=t('ms','мс');
  if(experimentScenario(a)==='stress'||experimentScenario(b)==='stress')return {label:t('Native stress runs are not directly comparable','Нагрузочные прогоны не сравниваются напрямую'),unit:'',rows:[]};
  if(experimentScenario(a)==='replication'){
    const targets=[...new Set([...(a.replication_results??[]).map(r=>r.region),...(b.replication_results??[]).map(r=>r.region)])].sort();
    const delivered=(run:Run,id:string)=>{const r=run.replication_results?.find(x=>x.region===id);return r?.delivered?observed(r.p95_ms):undefined;};
    return {label:t('ACK / delivery p95','p95 ACK / доставки'),unit:ms,rows:[
      {label:t('Master ACK','ACK master'),a:a.write_ack?.success?observed(a.write_ack.p95_ms):undefined,b:b.write_ack?.success?observed(b.write_ack.p95_ms):undefined},
      ...targets.map(id=>({label:id,a:delivered(a,id),b:delivered(b,id)})),
    ]};
  }
  const get=(r:Run,mode:Result['mode'])=>{
    const p=findPhase(r,mode);
    return p?observed(metric==='latency'?(p.success?p.p95_ms:undefined):metric==='throughput'?p.rps:p.pg_selects):undefined;
  };
  return {label:metric==='latency'?'HTTP p95':metric==='throughput'?'HTTP RPS':'PostgreSQL SELECT',unit:metric==='latency'?ms:metric==='throughput'?'RPS':'',
    rows:modes.map(mode=>({label:phaseLabel(mode,t),a:get(a,mode),b:get(b,mode)}))};
}
export function comparisonNetworkChanges(a:Run,b:Run,t:Translate) {
  const x=a.settings.network,y=b.settings.network;
  if(!x||!y)return undefined;
  const keys=['client_rtt_ms','cache_rtt_ms','db_rtt_ms'] as const;
  const labels=[t('Client ↔ profiles','Клиент ↔ профили'),t('Profiles ↔ cache','Профили ↔ кэш'),t('Profiles ↔ PostgreSQL','Профили ↔ PostgreSQL')];
  const changes:{label:string;a:number|undefined;b:number|undefined}[]=keys.flatMap((key,index)=>x[key]!==y[key]?[{label:labels[index]!,a:x[key],b:y[key]}]:[]);
  const known=(run:Run)=>new Set([...(run.topology?.replication_targets??[]),...Object.keys(run.settings.network?.replication_rtt_ms??{})]);
  const aTargets=known(a),bTargets=known(b);
  const targets=[...new Set([...aTargets,...bTargets])].sort();
  for(const id of targets){
    const first=aTargets.has(id)?x.replication_rtt_ms?.[id]??0:undefined,second=bTargets.has(id)?y.replication_rtt_ms?.[id]??0:undefined;
    if(first!==second)changes.push({label:t('Replication → ','Репликация → ')+id,a:first,b:second});
  }
  return changes;
}
