import type {NetworkSettings,Run} from './benchmark';
import {patterns} from './benchmark-workload';

export interface ValidationIssue {fields:readonly string[]; en:string;ru:string}
export const issue=(fields:readonly string[],en:string,ru:string):ValidationIssue=>({fields,en,ru});
export const bounded=(n:number,min:number,max:number)=>Number.isInteger(n)&&n>=min&&n<=max;
// One source for UI limits and feedback. These mirror loadbenchmark.Settings.defaults.
export const profileControls = [
  { key: 'requests', title: 'Requests / phase', ru: 'Запросов за этап', min: 100, max: 5000 },
  { key: 'concurrency', title: 'Concurrent requests', ru: 'Параллельные запросы', min: 1, max: 32 },
  { key: 'rps', title: 'Target RPS', ru: 'Целевой RPS', min: 20, max: 10000 },
  { key: 'seed', title: 'Trace seed', ru: 'Seed последовательности', min: 1, max: 2147483647 },
] as const;
export const httpLimits={writeRPS:2000,offerSeconds:300} as const;
export const replicationBounds={min:1,max:100} as const;
export const rttBounds={min:0,max:200} as const;
export const validRTT=(n:number)=>bounded(n,rttBounds.min,rttBounds.max);
export const networkValues=(network:NetworkSettings,replicationOnly=false)=>[...(replicationOnly?[]:[network.client_rtt_ms,network.cache_rtt_ms,network.db_rtt_ms]),...Object.values(network.replication_rtt_ms??{})];
export const validNetwork=(network:NetworkSettings,replicationOnly=false)=>networkValues(network,replicationOnly).every(validRTT);

export function networkIssue(network:NetworkSettings,replicationOnly=false):ValidationIssue|undefined {
  return validNetwork(network,replicationOnly)?undefined:issue(['network'],
    `Set every added RTT to a whole number from ${rttBounds.min}–${rttBounds.max} ms in the network settings.`,
    `В настройках сети задайте целые задержки RTT от ${rttBounds.min} до ${rttBounds.max} мс.`);
}
export function profileIssue(s:Run['settings']):ValidationIssue|undefined {
  const unlimited=s.rate_mode==='unlimited';
  const readMin=s.pulse?0:profileControls[2].min;
  const readMax=profileControls[2].max;
  const writeRPS=s.pulse?.write_rps??0;
  if(!unlimited){
    if(!bounded(s.rps,readMin,readMax))return issue(['rps'],`Set read RPS to a whole number from ${readMin} to ${readMax}. This is the generator limit, not cache capacity.`,`Укажите целый RPS чтения от ${readMin} до ${readMax}. Это предел нагрузчика, а не кэша.`);
    if(s.pulse&&!bounded(writeRPS,0,httpLimits.writeRPS))return issue(['write_rps'],`Set write RPS from 0 to ${httpLimits.writeRPS}. This is the generator limit, not cache capacity.`,`Укажите целый RPS записи от 0 до ${httpLimits.writeRPS}. Это предел нагрузчика, а не кэша.`);
    if(s.pulse&&s.rps+writeRPS<=0)return issue(['rps','write_rps'],'Set a positive read or write RPS. Zero disables that stream.','Укажите RPS чтения или записи больше нуля. Ноль отключает поток.');
  }
  for(const control of profileControls){
    if(control.key==='rps'||bounded(s[control.key],control.min,control.max))continue;
    const {min,max,key}=control;
    if(key==='requests')return issue([key],`In advanced settings, set ${min}–${max} requests per stage.`,`В расширенных настройках укажите от ${min} до ${max} запросов на этап.`);
    if(key==='concurrency')return issue([key],`In advanced settings, set ${min}–${max} simultaneous requests or select automatic mode for fixed RPS.`,`В расширенных настройках задайте от ${min} до ${max} одновременных запросов или включите авто для фиксированного RPS.`);
    if(key==='seed')return issue([key],`In advanced settings, enter a whole request sequence number from ${min} to ${max}.`,`В расширенных настройках укажите целый номер последовательности от ${min} до ${max}.`);
  }
  if(!unlimited&&s.pulse&&s.requests>httpLimits.offerSeconds*(s.rps+writeRPS))return issue(['requests','rps','write_rps'],`A stage can generate requests for up to ${httpLimits.offerSeconds} s. Raise RPS or lower requests per stage in advanced settings.`,`Подача на этап ограничена ${httpLimits.offerSeconds} с. Увеличьте RPS или уменьшите число запросов на этап в расширенных настройках.`);
  if(!patterns.includes(s.access_pattern??'hot'))return issue(['access_pattern'],'Choose a profile selection method in advanced settings.','Выберите способ выбора профилей в расширенных настройках.');
  return s.network&&networkIssue(s.network)||undefined;
}
export function replicationIssue(writes:number,network:NetworkSettings,topologyReady:boolean,regions:number):ValidationIssue|undefined {
  if(!topologyReady)return issue([],'Wait until the stand topology is ready.','Дождитесь готовности топологии стенда.');
  if(regions<2)return issue([],'Replication requires at least two regions. Open stand settings and configure 2 or more.','Для репликации нужно не менее двух регионов. В настройках стенда выберите 2 или больше.');
  const {min,max}=replicationBounds;
  if(!bounded(writes,min,max))return issue(['writes'],`Set ${min}–${max} sequential writes.`,`Укажите от ${min} до ${max} последовательных записей.`);
  return networkIssue(network,true);
}
