/** Native Gateway RPC workload; HTTP profile comparisons keep their own settings. */
export interface StressSettings {
  auto_concurrency?:boolean;
  read_rps:number;
  write_rps:number;
  duration_sec:number;
  read_concurrency:number;
  write_concurrency:number;
  read_regions:string[];
  payload_bytes:number;
}
export interface StressStats {
  target_rps:number;
  scheduled:number;
  started:number;
  success:number;
  errors:number;
  cancelled:number;
  dropped:number;
  late_dropped?:number;
  capacity_dropped?:number;
  not_scheduled:number;
  in_flight?:number;
  completed_rps:number;
  success_rps:number;
  p50_ms:number;
  p95_ms:number;
  p99_ms:number;
  misses:number;
  error_codes?:Record<string,number>;
}
export interface StressWindowStats {started:number;success:number;errors:number;cancelled:number;dropped:number;late_dropped?:number;capacity_dropped?:number;p95_ms:number}
export interface StressWindow {start_ms:number;end_ms:number;read:StressWindowStats;write:StressWindowStats}
export interface StressResult {
  protocol:string;
  write_region:string;
  read_regions:string[];
  prepare_ms:number;
  elapsed_ms:number;
  offered_ms:number;
  read:StressStats;
  write:StressStats;
  windows:StressWindow[];
}
export const maxStressRequests=315_000;
export const defaultStressSettings:StressSettings={auto_concurrency:true,read_rps:10_000,write_rps:500,duration_sec:10,read_concurrency:128,write_concurrency:16,read_regions:[],payload_bytes:128};
export const stressPlanned=(s:StressSettings)=>(s.read_rps+s.write_rps)*s.duration_sec;
const bounded=(n:number,min:number,max:number)=>Number.isInteger(n)&&n>=min&&n<=max;
/** Mirror API bounds, preserving a zero target for explicitly disabled streams. */
export function validStressSettings(s:StressSettings,regions:readonly string[]):boolean {
  return bounded(s.read_rps,0,20_000)&&bounded(s.write_rps,0,2_000)&&(s.read_rps+s.write_rps)>0&&
    bounded(s.duration_sec,1,30)&&stressPlanned(s)<=maxStressRequests&&
    bounded(s.read_concurrency,s.read_rps?1:0,256)&&bounded(s.write_concurrency,s.write_rps?1:0,64)&&
    bounded(s.payload_bytes,64,4096)&&
    (s.read_rps>0?s.read_regions.length>0&&new Set(s.read_regions).size===s.read_regions.length&&s.read_regions.every(id=>regions.includes(id)):s.read_regions.length===0);
}
export type StressPreset='mixed'|'read'|'write'|'smoke';
export function stressPreset(id:StressPreset,master:string|undefined):StressSettings {
  const base={...defaultStressSettings,read_regions:master?[master]:[]};
  switch(id){
    case 'mixed':return base;
    case 'read':return {...base,write_rps:0,write_concurrency:0};
    case 'write':return {...base,read_rps:0,read_concurrency:0,read_regions:[]};
    case 'smoke':return {...base,read_rps:200,write_rps:20,duration_sec:3,read_concurrency:16,write_concurrency:4};
  }
}
