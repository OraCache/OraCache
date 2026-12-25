import type {Run,Scenario} from './benchmark';

type Settings=Run['settings'];
/** Compare the workload on display with the editable next-run form, ignoring
 * server defaults or disabled worker limits that don't affect dispatch. */
export function workloadKey(s:Settings,scenario:Scenario):string{
  if(scenario==='stress'){
    const a=s.stress;if(!a)return 'unknown';
    return JSON.stringify([scenario,a.read_rps,a.write_rps,a.duration_sec,a.payload_bytes,[...a.read_regions].sort(),!!a.auto_concurrency,
      a.auto_concurrency?null:[a.read_concurrency,a.write_concurrency]]);
  }
  const n=s.network;
  if(scenario==='replication'){
    return JSON.stringify([scenario,s.requests,Object.entries(n?.replication_rtt_ms??{}).filter(([,v])=>v!==0).sort(([a],[b])=>a.localeCompare(b))]);
  }
  const unlimited=s.rate_mode==='unlimited',auto=!unlimited&&s.pulse?.auto_concurrency!==false;
  return JSON.stringify([scenario,s.view,s.access_pattern??'hot',s.requests,s.seed,unlimited,auto,auto?null:s.concurrency,
    unlimited?null:[s.rps,s.pulse?.write_rps??0],n?.client_rtt_ms??0,n?.cache_rtt_ms??0,n?.db_rtt_ms??0]);
}
