import {describe,expect,it} from 'vitest';
import {demoPresetSettings} from './benchmark-demo-presets';
import {maximumDraft,durationDraft} from './benchmark-duration';
import {workloadKey} from './benchmark-provenance';
import {defaultStressSettings} from './benchmark-stress-types';
describe('recorded scenario vs next draft',()=>{
 const make=()=>demoPresetSettings('mixed',['a','b']);
 it('does not confuse inactive controls with a new workload',()=>{
   const r=make();
   expect(workloadKey({...r,concurrency:32},'read')).toBe(workloadKey(r,'read'));
   expect(workloadKey({...r,seed:7},'read')).not.toBe(workloadKey(r,'read'));
   expect(workloadKey({...r,pulse:{auto_concurrency:true,write_rps:21}},'read')).not.toBe(workloadKey(r,'read'));
 });
 it('identifies timed duration independently of the compatibility request placeholder and separates maximum operation selection',()=>{
   const r=make();expect(workloadKey({...r,requests:3300},'read')).toBe(workloadKey(r,'read'));
   expect(workloadKey(durationDraft(r,30),'read')).not.toBe(workloadKey(r,'read'));
   expect(workloadKey(maximumDraft(r,true,false),'read')).not.toBe(workloadKey(maximumDraft(r,true,true),'read'));
 });
 it('separates native targets and honours selected read regions without depending on order',()=>{
   const r={...make(),stress:{...defaultStressSettings,read_regions:['a','b']}};
   expect(workloadKey({...r,stress:{...r.stress,read_regions:['b','a']}},'stress')).toBe(workloadKey(r,'stress'));
   const off={...r,stress:{...r.stress,write_rps:0}};
   expect(workloadKey({...off,stress:{...off.stress,saturate_write:true}},'stress')).not.toBe(workloadKey(off,'stress'));
   expect(workloadKey({...r,stress:{...r.stress,write_rps:2}},'stress')).not.toBe(workloadKey(r,'stress'));
 });
 it('uses the synthetic write count and nonzero replication link delays only in delivery tests',()=>{
   const r=make(),n={client_rtt_ms:0,db_rtt_ms:0,cache_rtt_ms:0};
   expect(workloadKey({...r,network:{...n,replication_rtt_ms:{a:0,b:0}}},'replication')).toBe(workloadKey({...r,network:n},'replication'));
   expect(workloadKey({...r,network:{...n,replication_rtt_ms:{a:100,b:0}}},'replication')).not.toBe(workloadKey(r,'replication'));
 });
});
