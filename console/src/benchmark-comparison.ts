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
      {label:`${phaseLabel(mode,t)} · PG exec / 100`,unit:ms,a:pgWorkValue(findPhase(a,mode),'execution'),b:pgWorkValue(findPhase(b,mode),'execution'),lower:true},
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
