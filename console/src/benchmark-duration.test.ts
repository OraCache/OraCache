import {describe,expect,it} from 'vitest';
import type {Run,Result} from './benchmark';
import {durationDraft,expectedOffers,maximumDraft,profileRequest,fixedDurationDraft} from './benchmark-duration';
import {demoPresetSettings} from './benchmark-demo-presets';
import {readComparisonConstraint,sameRequestPlan,completeEvidence} from './benchmark-repeatability';

const settings=durationDraft({...demoPresetSettings('mixed',[]),rps:2,pulse:{auto_concurrency:true,write_rps:1}},1);
function evidence():Run {
  const results:Result[]=(['direct','cold','warm'] as const).map((mode,i)=>{const selects=i===2?0:2;
    return {mode,requests:3,success:3,errors:0,duration_ms:1080,rps:3,p50_ms:1,p95_ms:4,p99_ms:5,db_selects:selects,pg_selects:selects,hits:i===2?2:0,misses:i===1?2:0,hit_rate:i===2?1:0,pulse:{read:{planned:2,scheduled:2,completed:2,sent:2,success:2,errors:0,late:0,capacity:0,p95_ms:4},write:{planned:1,scheduled:1,completed:1,sent:1,success:1,errors:0,late:0,capacity:0,p95_ms:5},ops:{select:selects,update:1,get:i?2:0,fill:i===1?2:0,invalidate:i?1:0},missing:0,limit:8,peak_in_flight:3,verified_writes:1,pg_updates:1,offered_ms:1000}};
  });
  return {state:'done',phase:'done',completed:9,total:9,settings:{...settings,requests:3},results,topology_status:'matched',workload_plan:{trace_version:'fixture-v2',access_pattern:'hot',requests:3,unique_profiles:3,repeat_requests:0,hot_requests:3,trace_sha256:'a'.repeat(64),operation_plan_sha256:'b'.repeat(64)}};
}
describe('timed HTTP compatibility and evidence',()=>{
 it('keeps duration through maximum toggles, sends zero only for saturation, and never rewrites legacy requests/pulse',()=>{
  const max=maximumDraft(settings,true,false);
  expect(expectedOffers(settings)).toBe(3);expect(profileRequest(settings)).toMatchObject({requests:300,rps:2,pulse:{duration_sec:1,write_rps:1}});
  expect(expectedOffers(max)).toBeUndefined();expect(profileRequest(max)).toMatchObject({requests:0,rps:0,pulse:{duration_sec:1,saturate_read:true,saturate_write:false,write_rps:0}});
  const fixed=fixedDurationDraft(durationDraft(max,30),200,20);expect(fixed.pulse).toEqual({duration_sec:30,auto_concurrency:true,write_rps:20});expect(expectedOffers(fixed)).toBe(6600);
  const legacy={...settings,requests:400,pulse:undefined};expect(profileRequest(legacy).requests).toBe(400);expect(profileRequest(legacy).pulse).toBeUndefined();
 });
 it('admits complete fixed duration evidence independent of normalized placeholder and rejects skips/unknown schedules',()=>{
  const run=evidence();expect(readComparisonConstraint(run)).toBeUndefined();
  const same={...run,settings:{...run.settings,requests:300}};expect(readComparisonConstraint(same)).toBeUndefined();expect(sameRequestPlan(run,same)).toBe(true);
  expect(sameRequestPlan(run,{...run,workload_plan:{...run.workload_plan!,operation_plan_sha256:'c'.repeat(64)}})).toBe(false);
  const skipped=structuredClone(run);skipped.results![1]!.pulse!.read.capacity=1;expect(readComparisonConstraint(skipped)).toBe('skips');
  const missing=structuredClone(run);delete missing.results![1]!.pulse!.read.scheduled;expect(readComparisonConstraint(missing)).toBe('workload');
 });
 it('never promotes maximum variable-volume samples to matched workload comparisons',()=>{
  const run=evidence();const max={...run,settings:{...maximumDraft(run.settings,true,true),requests:0},completed:3000,total:3000};
  expect(readComparisonConstraint(max)).toBe('maximum');expect(sameRequestPlan(max,max)).toBe(false);
 });
 it('rejects strict relative comparisons and repeatability when warm preparation is not confirmed, leaving legacy unchanged',()=>{
   const run=evidence(),prep={status:'settled' as const,wait_ms:50,samples:2,expected_queues:3,first_pending:0,last_pending:0};
   expect(completeEvidence(run)).toBe(true);expect(completeEvidence({...run,warm_preparation:prep})).toBe(true);
   for(const status of ['pending','unavailable'] as const){const incomplete={...run,warm_preparation:{...prep,status}};expect(readComparisonConstraint(incomplete)).toBe('warm_preparation');expect(completeEvidence(incomplete)).toBe(false);}
 });
});
