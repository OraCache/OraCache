import type {Result} from './benchmark';
import type {Translate} from './i18n';
import type {PulseCounts,PulseResult} from './benchmark-pulse';

// Server ledger is optional for historical records. Never fill gaps in the
// time series from this aggregate: the ledger has no response timestamps.
export interface PulseAccounting {
  verified:boolean;
  started_read:number;started_write:number;completed_read:number;completed_write:number;
  failed_read:number;failed_write:number;response_write_errors:number;
  select_attempts:number;update_attempts:number;ops:PulseCounts;
  dependency_error_version?:string;dependency_errors?:readonly DependencyError[];
  pool?:{max_open_connections:number;open_connections:number;in_use:number;wait_count:number;wait_ms:number};
  read_timeouts?:number;write_timeouts?:number;read_transport_errors?:number;write_transport_errors?:number;read_http_errors?:number;write_http_errors?:number;
}
export interface DependencyError {operation:'read'|'write';stage:string;cause:string;count:number}
const stages:Readonly<Record<string,readonly [string,string]>>={
 unknown:['Unknown stage','Неизвестный этап'],stripe_lock:['Profile lock','Блокировка профиля'],miss_lock:['Cache-fill lock','Блокировка заполнения'],db_select:['PostgreSQL SELECT','PostgreSQL SELECT'],db_update:['PostgreSQL UPDATE','PostgreSQL UPDATE'],cache_get:['Cache GET','GET кэша'],cache_recheck:['Cache recheck','Повтор GET кэша'],cache_fill:['Cache fill','Заполнение кэша'],cache_invalidate:['Cache invalidation','Инвалидация кэша'],cache_conflict_recheck:['Cache conflict recheck','Проверка конфликта кэша'],
};
const causes:Readonly<Record<string,readonly [string,string]>>={
 unknown:['Unknown cause','Неизвестная причина'],deadline:['Deadline exceeded','Истёк дедлайн'],cancelled:['Cancelled','Отменено'],network_timeout:['Network timeout','Сетевой тайм-аут'],network:['Network error','Сетевая ошибка'],integrity:['Integrity mismatch','Ошибка целостности'],protocol_status:['Unexpected status','Неожиданный статус'],conflict:['Conflict','Конфликт'],db_connection:['DB connection','Соединение с БД'],db_query_cancelled:['DB query cancelled','Запрос БД отменён'],db_serialization:['DB serialization','Конфликт сериализации БД'],db_deadlock:['DB deadlock','Взаимоблокировка БД'],db_lock_unavailable:['DB lock unavailable','Блокировка БД недоступна'],db_resource:['DB resource exhausted','Ресурсы БД исчерпаны'],db_constraint:['DB constraint','Ограничение БД'],db_other:['Other DB error','Другая ошибка БД'],
 grpc_cancelled:['gRPC cancelled','gRPC: отменено'],grpc_unknown:['gRPC unknown','gRPC: неизвестная ошибка'],grpc_invalid_argument:['gRPC invalid argument','gRPC: неверный аргумент'],grpc_deadline_exceeded:['gRPC deadline exceeded','gRPC: истёк дедлайн'],grpc_not_found:['gRPC not found','gRPC: не найдено'],grpc_already_exists:['gRPC already exists','gRPC: уже существует'],grpc_permission_denied:['gRPC permission denied','gRPC: доступ запрещён'],grpc_resource_exhausted:['gRPC resource exhausted','gRPC: ресурсы исчерпаны'],grpc_failed_precondition:['gRPC failed precondition','gRPC: предусловие не выполнено'],grpc_aborted:['gRPC aborted','gRPC: прервано'],grpc_out_of_range:['gRPC out of range','gRPC: вне диапазона'],grpc_unimplemented:['gRPC unimplemented','gRPC: не реализовано'],grpc_internal:['gRPC internal','gRPC: внутренняя ошибка'],grpc_unavailable:['gRPC unavailable','gRPC: недоступно'],grpc_data_loss:['gRPC data loss','gRPC: потеря данных'],grpc_unauthenticated:['gRPC unauthenticated','gRPC: не аутентифицировано'],
};
const taxonomyLabel=(labels:typeof stages,key:string,t:Translate)=>t(...(Object.hasOwn(labels,key)?labels[key]!:labels.unknown!));
export function dependencyErrorRows(a:PulseAccounting|undefined,t:Translate){
 if(a?.dependency_error_version!=='dependency-v1')return [];
 const rows=new Map<string,{operation:'GET'|'PUT';stage:string;cause:string;count:number}>();
 for(const row of a.dependency_errors??[]){
  if(!['read','write'].includes(row.operation)||!Number.isSafeInteger(row.count)||row.count<=0)continue;
  const operation=row.operation==='read'?'GET':'PUT',stage=taxonomyLabel(stages,row.stage,t),cause=taxonomyLabel(causes,row.cause,t),key=JSON.stringify([operation,stage,cause]);const previous=rows.get(key);
  rows.set(key,{operation,stage,cause,count:(previous?.count??0)+row.count});
 }
 return [...rows.values()].sort((a,b)=>b.count-a.count);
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
