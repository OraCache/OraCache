import type { Run,Result } from './benchmark';
import {durationBounds,expectedOffers,isTimed,isMaximum} from './benchmark-duration';
import {networkEvidence} from './benchmark-network-evidence';
import type { BenchmarkTopology } from './benchmark-topology';
import { modes, phaseLabel, type Phase } from './benchmark-chart-utils';
import type { Translate } from './i18n';

export const experimentScenario=(run:Run)=>run.settings.scenario==='stress'?'stress':run.settings.scenario==='replication'?'replication':'read';
const sorted=<T extends {id:string}>(values:readonly T[])=>[...values].sort((a,b)=>a.id<b.id?-1:a.id>b.id?1:0);
const regionTargets=(run:Run)=>[...(run.topology?.regions.filter(r=>r.role==='slave').map(r=>r.id)??[])].sort();
const validCount=(n:number)=>Number.isSafeInteger(n)&&n>=0;
const validMS=(n:number)=>Number.isFinite(n)&&n>=0;
const same=(a:unknown,b:unknown)=>JSON.stringify(a)===JSON.stringify(b);

function readPlanProven(run:Run):boolean {
  const p=run.workload_plan;
  return !!p&&!!p.trace_version&&/^[a-f0-9]{64}$/.test(p.trace_sha256)&&p.requests===expectedOffers(run.settings)&&
    p.access_pattern===(run.settings.access_pattern??'hot')&&validCount(p.unique_profiles)&&validCount(p.repeat_requests)&&
    p.unique_profiles+p.repeat_requests===p.requests&&validCount(p.hot_requests)&&p.hot_requests<=p.requests;
}

/** Request plan identity does not assert identical WAN, placement or host load.
 * Legacy runs with no observed fingerprint/probe protocol remain absolute-only.
 */
export function sameRequestPlan(a:Run,b:Run):boolean {
  if(experimentScenario(a)==='stress'||experimentScenario(b)==='stress'||experimentScenario(a)!==experimentScenario(b))return false;
  if(experimentScenario(a)==='replication'){
    if(a.settings.requests!==b.settings.requests)return false;
    const p=a.replication_plan,q=b.replication_plan;
    return !!p&&!!q&&!!p.protocol&&!!p.shard_strategy&&p.protocol===q.protocol&&p.shard_strategy===q.shard_strategy&&
      p.poll_interval_ms>0&&p.slave_deadline_ms>0&&p.poll_interval_ms===q.poll_interval_ms&&p.slave_deadline_ms===q.slave_deadline_ms&&
      same(regionTargets(a),regionTargets(b))&&
      (p.shard_strategy!=='fixed_round_robin'||(a.topology!==undefined&&b.topology!==undefined&&a.topology.partition_count===b.topology.partition_count));
  }
  const x=a.settings,y=b.settings;
  if(isMaximum(x)||isMaximum(y)||expectedOffers(x)!==expectedOffers(y)||x.pulse?.duration_sec!==y.pulse?.duration_sec)return false;
  if(isTimed(x)&&(!/^[a-f0-9]{64}$/.test(a.workload_plan?.operation_plan_sha256??'')||a.workload_plan?.operation_plan_sha256!==b.workload_plan?.operation_plan_sha256))return false;
  return readPlanProven(a)&&readPlanProven(b)&&a.workload_plan!.trace_version===b.workload_plan!.trace_version&&a.workload_plan!.trace_sha256===b.workload_plan!.trace_sha256&&
    (x.profile_count??10000)===(y.profile_count??10000) && !!x.pulse===!!y.pulse && x.pulse?.write_rps===y.pulse?.write_rps && x.pulse?.auto_concurrency===y.pulse?.auto_concurrency && x.view===y.view&&(x.access_pattern??'hot')===(y.access_pattern??'hot')&&x.seed===y.seed&&x.concurrency===y.concurrency&&
    (x.rate_mode??'fixed')===(y.rate_mode??'fixed')&&x.rps===y.rps;
}

/** A complete phase has all requested successful responses, matched SQL
 * counters and no known statistics reset/inconsistency. */
export function completeReadPhase(r:Result|undefined,n:number):boolean {
  return !!r&&r.requests===n&&r.success===n&&r.errors===0&&validMS(r.p50_ms)&&validMS(r.p95_ms)&&validMS(r.p99_ms)&&r.p50_ms<=r.p95_ms&&r.p95_ms<=r.p99_ms&&validMS(r.rps)&&
    validCount(r.db_selects)&&r.db_selects===r.pg_selects&&!['reset_or_eviction','counter_decreased','counter_inconsistent'].includes(r.pg_work_issue??'');
}
/** Shared gate for the HTTP comparison matrix, detailed charts, history
 * and standalone report. Raw observations remain available when it fails. */
export type ReadComparisonConstraint='maximum'|'incomplete'|'topology'|'network'|'errors'|'skips'|'counters'|'workload';
export function readComparisonConstraint(run?:Run):ReadComparisonConstraint|undefined {
  if(!run||experimentScenario(run)!=='read'||run.state!=='done'||run.completed!==run.total)return 'incomplete';
  const maximum=isMaximum(run.settings);
  const n=expectedOffers(run.settings);if(!maximum&&(n===undefined||!validCount(n)||n===0))return 'incomplete';
  const timed=isTimed(run.settings),duration=run.settings.pulse?.duration_sec;
  if(timed&&(run.settings.rate_mode!=='fixed'||!Number.isInteger(duration)||duration!<durationBounds.min||duration!>durationBounds.max))return 'incomplete';
  if(run.topology_status!=='matched')return 'topology';
  const network=networkEvidence(run),rtt=run.settings.network;
  if(network==='failed'||network==='partial'||(network==='legacy'&&rtt&&[rtt.client_rtt_ms,rtt.db_rtt_ms,rtt.cache_rtt_ms].some(x=>x>0)))return 'network';
  const rows=modes.map(m=>run.results?.find(r=>r.mode===m)).filter((r):r is Result=>r!==undefined);
  if(rows.length!==modes.length||run.results?.length!==modes.length)return 'incomplete';
  if(rows.some(r=>r.errors||r.pulse&&(r.pulse.read.errors||r.pulse.write.errors)))return 'errors';
  if(rows.some(({pulse:p})=>p&&(p.read.late||p.write.late||p.read.capacity||p.write.capacity)))return 'skips';
  if(rows.some(r=>{
    const p=r.pulse;
    return !validCount(r.db_selects)||r.db_selects!==r.pg_selects||['reset_or_eviction','counter_decreased','counter_inconsistent'].includes(r.pg_work_issue??'')||
      p&&(p.missing!==0||p.ops.select!==r.pg_selects||(p.write.success>0||p.pg_updates!==undefined)&&p.ops.update!==p.pg_updates);
  }))return 'counters';
  if(maximum)return rows.some(r=>!r.pulse||r.requests===0||r.success===0)?'incomplete':'maximum';
  if(n===undefined)return 'incomplete';
  const first=rows[0]!;
  if(timed&&rows.some(r=>!r.pulse||(['read','write'] as const).some(op=>{const planned=duration!*(op==='read'?run.settings.rps:run.settings.pulse!.write_rps);const observed=r.pulse![op];return observed.planned!==planned||observed.scheduled!==planned||observed.completed!==planned;})))return 'workload';
  if(rows.some(r=>!completeReadPhase(r,n)||!!r.pulse!==!!run.settings.pulse||
    (r.pulse?.read.success??r.success)!==(first.pulse?.read.success??first.success)||(r.pulse?.write.success??0)!==(first.pulse?.write.success??0)||
    r.pulse&&(r.pulse.read.success+r.pulse.write.success!==r.success||r.pulse.read.sent!==r.pulse.read.success||r.pulse.write.sent!==r.pulse.write.success||
      [r.pulse.read,r.pulse.write].some(op=>!validCount(op.success)||op.success>0&&(op.p95_ms===undefined||!validMS(op.p95_ms))))))return 'workload';
  return undefined;
}

export function completeEvidence(run:Run):boolean {
  const scenario=experimentScenario(run);
  // Native stress has separate operation pools, not the fixed read/probe plan.
  if(scenario==='stress')return false;
  if(scenario==='read')return readComparisonConstraint(run)===undefined;
  const network=networkEvidence(run);
  if((network!=='legacy'&&network!=='verified')||(run.topology_status!==undefined&&run.topology_status!=='matched')||run.state!=='done'||run.completed!==run.total||!validCount(run.settings.requests)||run.settings.requests===0)return false;
  const n=run.settings.requests;
  const a=run.write_ack,targets=regionTargets(run),rows=run.replication_results??[];
  return !!a&&targets.length>0&&a.attempted===n&&a.success===n&&a.errors===0&&(a.cancelled??0)===0&&validMS(a.p95_ms)&&
    rows.length===targets.length&&same(rows.map(r=>r.region).sort(),targets)&&
    rows.every(r=>r.attempted===n&&r.delivered===n&&r.mismatches===0&&r.timeouts===0&&(r.cancelled??0)===0&&validMS(r.p95_ms));
}

/** Normalize only ordering; preserve actual topology revisions, roles, IDs,
 * leaders, membership and readiness. Does not assert stability during a run. */
export function safeRevision(value:number|string|undefined):string|undefined {
  return typeof value==='string'&&/^\d+$/.test(value)?value:typeof value==='number'&&Number.isSafeInteger(value)&&value>=0?String(value):undefined;
}
export function recordedTopologyKey(topology:BenchmarkTopology|undefined):string|undefined {
  if(!topology?.ready||!topology.routing_mode||!topology.regions.length||!topology.partition_count||safeRevision(topology.revision)===undefined||(topology.routing_revision!==undefined&&safeRevision(topology.routing_revision)===undefined))return undefined;
  const regions=sorted(topology.regions);
  if(regions.filter(r=>r.role==='master').length!==1||regions.some(r=>!r.id||!r.role||!r.gateways.length||!r.partitions.length||
    r.gateways.some(g=>!g.id||typeof g.ready!=='boolean'||(g.route_revision!==undefined&&safeRevision(g.route_revision)===undefined)||(g.routing_revision!==undefined&&safeRevision(g.routing_revision)===undefined))||r.partitions.some(p=>!p.group_id||!p.leader||!p.replicas.length||
      p.replicas.some(n=>!n.id||!n.role||typeof n.ready!=='boolean'))))return undefined;
  return JSON.stringify({
    revision:safeRevision(topology.revision),routing:topology.routing_mode,routingRevision:safeRevision(topology.routing_revision)??null,
    partitions:topology.partition_count,targets:[...(topology.replication_targets??[])].sort(),
    regions:regions.map(r=>({id:r.id,role:r.role,gateways:sorted(r.gateways).map(g=>[g.id,g.ready,g.address??null,safeRevision(g.route_revision)??null,safeRevision(g.routing_revision)??null,g.read_routes??null,g.write_routes??null,g.issue??null]),
      partitions:[...r.partitions].sort((a,b)=>a.id-b.id).map(p=>[p.id,p.group_id,p.leader,p.observed_term??null,p.membership_config_index??null,p.membership_term??null,p.membership_confirmed??null,p.membership_joint??null,p.membership_matches??null,sorted(p.replicas).map(n=>[n.id,n.role,n.ready,n.address??null,n.peer_id??null])])}))
  });
}
function networkKey(run:Run):string|undefined {
  const n=run.settings.network;
  if(!n)return undefined;
  const targets=regionTargets(run);
  const links=[n.client_rtt_ms,n.cache_rtt_ms,n.db_rtt_ms];
  const replication=Object.entries(n.replication_rtt_ms??{});
  if(links.some(v=>!validCount(v)||v>200)||replication.some(([id,v])=>!targets.includes(id)||!validCount(v)||v>200))return undefined;
  // Missing per-region RTT means configured zero. HTTP links are not exercised
  // by a replication probe, but are still matched for identical recorded settings.
  return JSON.stringify([links,targets.map(id=>[id,n.replication_rtt_ms?.[id]??0])]);
}

export function sameRecordedConditions(a:Run,b:Run):boolean {
  if(!sameRequestPlan(a,b)||!completeEvidence(a)||!completeEvidence(b)||networkEvidence(a)!==networkEvidence(b)||a.topology_status!==b.topology_status)return false;
  if (!!a.deployment!==!!b.deployment) return false;
  if (a.deployment&&b.deployment&&(a.deployment.source_revision!==b.deployment.source_revision||a.deployment.source_dirty!==b.deployment.source_dirty||a.deployment.source_dirty&&a.deployment.receipt_id!==b.deployment.receipt_id)) return false;
  if (experimentScenario(a)==='read') {
    // Older runs have no observed database configuration. They can still be
    // compared with one another, but cannot prove they match a known setup.
    if (!!a.database!==!!b.database) return false;
    if (a.database && b.database && (a.database.profile_count!==b.database.profile_count || a.database.shared_buffers_bytes!==b.database.shared_buffers_bytes)) return false;
  }
  const topology=recordedTopologyKey(a.topology),network=networkKey(a);
  return topology!==undefined&&network!==undefined&&topology===recordedTopologyKey(b.topology)&&network===networkKey(b);
}

export function repetitionCohort(selected:Run,history:readonly Run[]):Run[] {
  if(!selected.id||!sameRecordedConditions(selected,selected))return [];
  const seen=new Set<string>();
  const entries:Run[]=[];
  for(const candidate of [selected,...history]){
    if(candidate.id&&!seen.has(candidate.id)&&sameRecordedConditions(selected,candidate)){
      seen.add(candidate.id);entries.push(candidate);
    }
  }
  return entries;
}
export function median(values:readonly number[]):number|undefined {
  if(!values.length||values.some(v=>!Number.isFinite(v)))return undefined;
  const ordered=[...values].sort((a,b)=>a-b);
  const middle=Math.floor(ordered.length/2);
  return ordered.length%2?ordered[middle]:(ordered[middle-1]!+ordered[middle]!)/2;
}
export interface RepeatedMetric {
  readonly key:string;readonly label:string;readonly samples:readonly {readonly id:string;readonly value:number}[];
  readonly minimum:number;readonly maximum:number;readonly median:number;
}
export function repeatedMetrics(cohort:readonly Run[],t:Translate):RepeatedMetric[] {
  const first=cohort[0];
  if(!first||experimentScenario(first)==='stress'||cohort.length<2)return [];
  const definitions:{key:string;label:string;value:(r:Run)=>number|undefined}[]=experimentScenario(first)==='read'?
    modes.map((mode:Phase)=>({key:mode,label:phaseLabel(mode,t),value:r=>r.results?.find(x=>x.mode===mode)?.p95_ms})):
    [{key:'ack',label:t('Master ACK','ACK master'),value:r=>r.write_ack?.p95_ms},
      ...regionTargets(first).map(region=>({key:region,label:region,value:(r:Run)=>r.replication_results?.find(x=>x.region===region)?.p95_ms}))];
  return definitions.flatMap(metric=>{
    const samples=cohort.flatMap(r=>{const value=metric.value(r);return r.id&&value!==undefined&&validMS(value)?[{id:r.id,value}]:[];});
    if(samples.length!==cohort.length)return [];
    const values=samples.map(s=>s.value),middle=median(values);
    return middle===undefined?[]:[{key:metric.key,label:metric.label,samples,minimum:Math.min(...values),maximum:Math.max(...values),median:middle}];
  });
}
