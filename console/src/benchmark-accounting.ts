import type {Result} from './benchmark';
import type {PulseCounts,PulseResult} from './benchmark-pulse';

// Server ledger is optional for historical records. Never fill gaps in the
// time series from this aggregate: the ledger has no response timestamps.
export interface PulseAccounting {
  verified:boolean;
  started_read:number;started_write:number;completed_read:number;completed_write:number;
  failed_read:number;failed_write:number;response_write_errors:number;
  select_attempts:number;update_attempts:number;ops:PulseCounts;
  pool?:{max_open_connections:number;open_connections:number;in_use:number;wait_count:number;wait_ms:number};
  read_timeouts?:number;write_timeouts?:number;read_transport_errors?:number;write_transport_errors?:number;read_http_errors?:number;write_http_errors?:number;
}
export interface PulseAdaptiveWindow {
  start_ms:number;end_ms:number;limit:number;next_limit:number;in_flight:number;peak_in_flight:number;mean_in_flight:number;
  success:number;errors:number;mean_latency_ms:number;reason:string;
}
export interface PulseAdaptive {policy:string;read?:PulseAdaptiveWindow[];write?:PulseAdaptiveWindow[]}
export function adaptiveRange(windows?:PulseAdaptiveWindow[]){
  const measured=windows?.filter(w=>Number.isSafeInteger(w.limit)&&w.limit>0&&Number.isSafeInteger(w.peak_in_flight)&&w.peak_in_flight>=0);
  return measured?.length?{min:Math.min(...measured.map(w=>w.limit)),max:Math.max(...measured.map(w=>w.limit)),peak:Math.max(...measured.map(w=>w.peak_in_flight))}:undefined;
}
const count=(n:number|undefined)=>Number.isSafeInteger(n)&&n!>=0;
export const phaseOps=(pulse?:PulseResult):PulseCounts|undefined=>pulse?.accounting?pulse.accounting.verified===true?pulse.accounting.ops:undefined:pulse?.missing===0?pulse.ops:undefined;
export function consistentPhaseCounters(r:Result):boolean {
  const p=r.pulse,a=p?.accounting;
  if(!count(r.db_selects)||!count(r.pg_selects)||['reset_or_eviction','counter_decreased','counter_inconsistent'].includes(r.pg_work_issue??''))return false;
  if(!p)return r.db_selects===r.pg_selects;
  if(a)return a.verified===true&&count(a.select_attempts)&&a.select_attempts===r.db_selects&&count(a.ops.select)&&a.ops.select<=r.pg_selects&&r.pg_selects<=a.select_attempts&&count(a.update_attempts)&&count(a.ops.update)&&a.ops.update===p.pg_updates&&a.ops.update<=a.update_attempts;
  return r.db_selects===r.pg_selects&&p.missing===0&&p.ops.select===r.pg_selects&&(!(p.write.success>0||p.pg_updates!==undefined)||p.ops.update===p.pg_updates);
}
export function normalizedSQL(r:Result,op:'read'|'write'):number|undefined {
  const success=r.pulse?.[op].success,sql=op==='read'?r.pg_selects:r.pulse?.pg_updates;
  return consistentPhaseCounters(r)&&count(sql)&&count(success)&&success!>0?sql!*100/success!:undefined;
}
