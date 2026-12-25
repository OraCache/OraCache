import {bounded,issue,type ValidationIssue} from './benchmark-validation';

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
export const stressBounds={read_rps:{min:0,max:20_000},write_rps:{min:0,max:2_000},duration_sec:{min:1,max:30},read_concurrency:{min:0,max:256},write_concurrency:{min:0,max:64},payload_bytes:{min:64,max:4096}} as const;
/** Mirror API bounds, preserving a zero target for explicitly disabled streams. */
export function stressIssue(s:StressSettings,regions:readonly string[]):ValidationIssue|undefined {
  const bounds=stressBounds;
  for(const key of ['read_rps','write_rps'] as const){
    const {min,max}=bounds[key];
    if(!bounded(s[key],min,max))return issue([key],`Set ${key==='read_rps'?'GET':'PUT'} RPS from ${min} to ${max}, whole numbers. This is the generator limit, not cache capacity.`,`Укажите целый ${key==='read_rps'?'GET':'PUT'} RPS от ${min} до ${max}. Это предел нагрузчика, а не кэша.`);
  }
  if(s.read_rps+s.write_rps<=0)return issue(['read_rps','write_rps'],'Set a positive GET or PUT RPS. Zero disables a stream.','Укажите GET или PUT RPS больше нуля. Ноль отключает поток.');
  if(!bounded(s.duration_sec,bounds.duration_sec.min,bounds.duration_sec.max))return issue(['duration_sec'],`Set duration to ${bounds.duration_sec.min}–${bounds.duration_sec.max} seconds.`,`Укажите длительность от ${bounds.duration_sec.min} до ${bounds.duration_sec.max} секунд.`);
  if(stressPlanned(s)>maxStressRequests)return issue(['read_rps','write_rps','duration_sec'],`Generator limit: ${maxStressRequests.toLocaleString('en-US')} RPC attempts per test. Lower RPS or duration.`,`Лимит нагрузчика: ${maxStressRequests.toLocaleString('ru-RU')} RPC за тест. Уменьшите RPS или длительность.`);
  for(const key of ['read_concurrency','write_concurrency'] as const){
    const min=(key==='read_concurrency'?s.read_rps:s.write_rps)>0?1:0,max=bounds[key].max;
    if(!bounded(s[key],min,max))return issue([key],`Set ${key==='read_concurrency'?'GET':'PUT'} concurrency to ${min}–${max} or turn on automatic mode.`,`Укажите от ${min} до ${max} одновременных ${key==='read_concurrency'?'GET':'PUT'}-запросов или включите авто.`);
  }
  if(!bounded(s.payload_bytes,bounds.payload_bytes.min,bounds.payload_bytes.max))return issue(['payload_bytes'],`Set value size to ${bounds.payload_bytes.min}–${bounds.payload_bytes.max} bytes.`,`Укажите размер значения от ${bounds.payload_bytes.min} до ${bounds.payload_bytes.max} байт.`);
  if(s.read_rps>0?!(s.read_regions.length>0&&s.read_regions.length<=4&&new Set(s.read_regions).size===s.read_regions.length&&s.read_regions.every(id=>regions.includes(id))):s.read_regions.length!==0)return issue(['read_regions'],'Select available read regions (1–4), or set GET RPS to zero.','Выберите доступные регионы чтения (1–4) или задайте GET RPS = 0.');
  return undefined;
}
export function validStressSettings(s:StressSettings,regions:readonly string[]):boolean {return !stressIssue(s,regions);}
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
