import {describe,it,expect} from 'vitest';
import type {Result} from './benchmark';
import {consistentPhaseCounters,normalizedSQL,phaseOps,dependencyErrorRows} from './benchmark-accounting';
const op={sent:100,success:80,errors:20,late:0,capacity:0};
const row:Result={mode:'cold',requests:200,success:160,errors:40,duration_ms:1000,rps:200,p50_ms:1,p95_ms:4,p99_ms:8,db_selects:60,pg_selects:55,hits:30,misses:50,hit_rate:.375,pulse:{read:op,write:op,ops:{select:50,update:75,get:80,fill:50,invalidate:75},missing:20,peak_in_flight:20,limit:256,verified_writes:75,pg_updates:82,accounting:{verified:true,started_read:95,started_write:95,completed_read:95,completed_write:95,failed_read:10,failed_write:10,response_write_errors:3,select_attempts:60,update_attempts:90,ops:{select:54,update:82,get:90,fill:54,invalidate:82}}}};
describe('phase-only authoritative accounting',()=>{
 it('uses actual PostgreSQL counts reconciled against attempted and completed server work, not the partial response count',()=>{expect(consistentPhaseCounters(row)).toBe(true);expect(phaseOps(row.pulse)?.get).toBe(90);expect(normalizedSQL(row,'read')).toBe(68.75);expect(normalizedSQL(row,'write')).toBe(102.5);});
 it('suppresses normalization for unverified ledger, mismatched bounds, reset or missing SQL totals; does not invent a zero',()=>{for(const r of [{...row,pg_selects:61},{...row,pg_selects:53},{...row,pg_work_issue:'counter_decreased'},{...row,pulse:{...row.pulse!,pg_updates:undefined}},{...row,pulse:{...row.pulse!,accounting:{...row.pulse!.accounting!,verified:false}}}]){expect(normalizedSQL(r,'read')).toBeUndefined();expect(normalizedSQL(r,'write')).toBeUndefined();}expect(phaseOps({...row.pulse!,accounting:{...row.pulse!.accounting!,verified:false}})).toBeUndefined();});
 it('keeps legacy missing response counters unknown, and complete matching legacy evidence usable',()=>{const legacy={...row,pulse:{...row.pulse!,accounting:undefined}};expect(phaseOps(legacy.pulse)).toBeUndefined();expect(normalizedSQL(legacy,'read')).toBeUndefined();const complete={...legacy,db_selects:50,pg_selects:50,pulse:{...legacy.pulse,missing:0,pg_updates:75}};expect(consistentPhaseCounters(complete)).toBe(true);expect(normalizedSQL(complete,'write')).toBe(93.75);});
});

it('decodes only known versioned error classes, preserves grouped counts and excludes raw unknown labels',()=>{
 const a=row.pulse!.accounting!,t=(en:string)=>en;
 const dependency_errors=[{operation:'read' as const,stage:'cache_get',cause:'grpc_deadline_exceeded',count:3},{operation:'read' as const,stage:'cache_get',cause:'grpc_deadline_exceeded',count:2},{operation:'write' as const,stage:'db_update',cause:'db_deadlock',count:1},{operation:'read' as const,stage:'<private-key>',cause:'<raw-error>',count:1}];
 expect(dependencyErrorRows({...a,dependency_errors},t)).toEqual([]);
 expect(dependencyErrorRows({...a,dependency_error_version:'dependency-v1',dependency_errors},t)).toEqual([{operation:'GET',stage:'Cache GET',cause:'gRPC deadline exceeded',count:5},{operation:'PUT',stage:'PostgreSQL UPDATE',cause:'DB deadlock',count:1},{operation:'GET',stage:'Unknown stage',cause:'Unknown cause',count:1}]);
});
