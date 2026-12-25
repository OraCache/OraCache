import {describe,expect,it} from 'vitest';
import {renderToStaticMarkup} from 'react-dom/server';
import type {Run,Result} from './benchmark';
import type {BenchmarkTopology} from './benchmark-topology';
import {completeEvidence,median,recordedTopologyKey,repeatedMetrics,repetitionCohort,sameRecordedConditions,sameRequestPlan} from './benchmark-repeatability';
import {RepeatabilityPanel} from './benchmark-repeatability-panel';
import {topologyObservationLabel,topologySnapshotRows,gatewaySnapshotRows} from './benchmark-topology-observation';
import {english} from './i18n';

const top:BenchmarkTopology={ready:true,revision:1,partition_count:1,routing_mode:'fixed',replication_targets:['b'],regions:[
  {id:'a',role:'master',gateways:[{id:'ag1',ready:true},{id:'ag2',ready:true}],partitions:[{id:0,group_id:'a-p0',leader:'a1',replicas:[{id:'a1',role:'leader',ready:true},{id:'a2',role:'follower',ready:true}]}]},
  {id:'b',role:'slave',gateways:[{id:'bg',ready:true}],partitions:[{id:0,group_id:'b-p0',leader:'b1',replicas:[{id:'b1',role:'leader',ready:true}]}]}
]};
const result:Result={mode:'direct',requests:100,success:100,errors:0,duration_ms:1000,rps:100,p50_ms:1,p95_ms:4,p99_ms:8,db_selects:100,pg_selects:100,hits:0,misses:0,hit_rate:0};
const checks=['applied','prepared','after_direct','after_cold','before_cleanup','cleared'].map((stage,i)=>({stage,status:'matched' as const,observed_at:new Date(1760000000000+i*1000).toISOString(),verified_proxies:3}));
const base:Run={topology_status:'matched',network_checks:checks,id:'a'.repeat(32),state:'done',phase:'done',completed:350,total:350,settings:{scenario:'read',view:'overview',requests:100,concurrency:8,rps:100,rate_mode:'fixed',seed:42,access_pattern:'hot',network:{client_rtt_ms:4,cache_rtt_ms:4,db_rtt_ms:60,replication_rtt_ms:{b:0}}},
  workload_plan:{trace_version:'pcg-profile-id-v1',access_pattern:'hot',requests:100,unique_profiles:80,repeat_requests:20,hot_requests:80,trace_sha256:'0123456789abcdef'.repeat(4)},
  topology:top,results:[result,{...result,mode:'cold',p95_ms:8},{...result,mode:'warm',p95_ms:2,pg_selects:0,db_selects:0,hits:100,hit_rate:1}]};
const next=(id:string,p95:number):Run=>({...base,id:id.repeat(32),results:base.results!.map(r=>r.mode==='warm'?{...r,p95_ms:p95}:r)});
describe('repeatability uses demonstrated records',()=>{
  it('only includes distinct, complete independent runs with matching actual conditions',()=>{
    const b=next('b',3),c=next('c',5);
    const changedWAN={...next('d',3),settings:{...base.settings,network:{...base.settings.network!,db_rtt_ms:100}}};
    const changedTopology={...next('e',3),topology:{...top,revision:2}};
    const legacy={...next('f',3),workload_plan:undefined};
    const partial={...next('1',3),state:'cancelled' as const};
    const inconsistent={...next('2',3),results:base.results!.map(r=>({...r,pg_selects:r.pg_selects+1}))};
    expect(sameRequestPlan(base,changedWAN)).toBe(true);
    expect(sameRecordedConditions(base,changedWAN)).toBe(false);
    expect(sameRequestPlan(legacy,legacy)).toBe(false);
    expect(completeEvidence(inconsistent)).toBe(false);
    expect(completeEvidence({...base,results:[result]})).toBe(false);
    const noTopology={...base,topology_status:undefined};
    const unverifiedWAN={...base,network_checks:undefined};
    expect(completeEvidence(noTopology)).toBe(false);expect(repetitionCohort(noTopology,[base])).toEqual([]);
    expect(completeEvidence(unverifiedWAN)).toBe(false);expect(repetitionCohort(unverifiedWAN,[base])).toEqual([]);
    const cohort=repetitionCohort(base,[base,b,c,changedWAN,changedTopology,legacy,partial,inconsistent]);
    expect(cohort.map(r=>r.id)).toEqual([base.id,b.id,c.id]);
    expect(repeatedMetrics(cohort,english).find(m=>m.key==='warm')).toMatchObject({median:3,minimum:2,maximum:5});
    expect(median([3,5])).toBe(4);
    expect(median([8,3,5])).toBe(5);
    expect(median([])).toBeUndefined();
    const html=renderToStaticMarkup(<RepeatabilityPanel selected={base} history={cohort} select={()=>{}} canPrepare prepare={()=>{}}/>);
    expect(html).toContain('3 matching recorded runs');
    expect(html).toContain('Median and observed range');
    expect(html).toContain('not a pooled p95');
    expect(html).toContain('Reuse settings');
    expect(html).toContain('#cccccccc');
  });
  it('ignores topology ordering, not real membership or leader changes',()=>{
    const reversed={...top,regions:[...top.regions].reverse().map(r=>({...r,gateways:[...r.gateways].reverse(),partitions:r.partitions.map(p=>({...p,replicas:[...p.replicas].reverse()}))}))};
    expect(recordedTopologyKey(reversed)).toBe(recordedTopologyKey(top));
    const replaced={...top,regions:top.regions.map(r=>({...r,partitions:r.partitions.map(p=>({...p,leader:'different'}))}))};
    expect(recordedTopologyKey(replaced)).not.toBe(recordedTopologyKey(top));
    expect(recordedTopologyKey({...top,ready:false})).toBeUndefined();
  });
  it('distinguishes actual route and applied membership observations from the legacy snapshot',()=>{
    const enriched:BenchmarkTopology={...top,regions:top.regions.map(r=>({...r,
      gateways:r.gateways.map(g=>({...g,address:g.id+':9000',route_revision:1,read_routes:1,write_routes:1})),
      partitions:r.partitions.map(p=>({...p,observed_term:'2',membership_term:'2',membership_config_index:'12',membership_confirmed:true,membership_joint:false,membership_matches:true,
        replicas:p.replicas.map((n,i)=>({...n,peer_id:String(i+1),address:n.id+':9001'}))}))}))};
    const observed:Run={...base,topology:enriched,topology_end:enriched,topology_status:'matched'};
    expect(sameRecordedConditions(base,observed)).toBe(false);
    expect(sameRecordedConditions(observed,observed)).toBe(true);
    expect(completeEvidence({...observed,topology_status:'changed'})).toBe(false);
    expect(completeEvidence({...observed,topology_status:'unavailable'})).toBe(false);
    const newTerm={...enriched,regions:enriched.regions.map(r=>({...r,partitions:r.partitions.map(p=>({...p,observed_term:'3',membership_term:'3'}))}))};
    expect(recordedTopologyKey(newTerm)).not.toBe(recordedTopologyKey(enriched));
    expect(topologyObservationLabel(observed,english)).toBe('Start/end snapshots match');
    expect(topologyObservationLabel({...base,topology_status:undefined},english)).toBe('End snapshot not recorded');
    expect(topologySnapshotRows(enriched,'Start',english)[0]).toContain('12');
    expect(gatewaySnapshotRows(enriched,'End',english)[0]).toContain('ag1:9000');
  });
  it('keeps ACK and individual regional delivery as separate repeated metrics',()=>{
    const replication:Run={...base,network_checks:checks.filter(c=>['applied','before_cleanup','cleared'].includes(c.stage)),id:'a'.repeat(32),settings:{...base.settings,scenario:'replication',requests:4,concurrency:1,rps:0,rate_mode:'unlimited'},completed:4,total:4,results:[],workload_plan:undefined,
      replication_plan:{protocol:'route-observation-v2',shard_strategy:'fixed_round_robin',poll_interval_ms:20,slave_deadline_ms:5000},
      write_ack:{attempted:4,success:4,errors:0,p50_ms:1,p95_ms:2,p99_ms:2},replication_results:[{region:'b',attempted:4,delivered:4,mismatches:0,timeouts:0,p50_ms:20,p95_ms:30,p99_ms:30}]};
    const second={...replication,id:'c'.repeat(32),write_ack:{...replication.write_ack!,p95_ms:4},replication_results:[{...replication.replication_results![0]!,p95_ms:50}]};
    expect(repeatedMetrics(repetitionCohort(replication,[second]),english).map(m=>[m.key,m.median])).toEqual([['ack',3],['b',40]]);
    expect(completeEvidence({...second,replication_results:[{...second.replication_results[0]!,timeouts:1}]})).toBe(false);
    expect(sameRequestPlan(replication,{...second,replication_plan:{...second.replication_plan!,poll_interval_ms:40}})).toBe(false);
  });
});

it('classifies native stress separately and excludes it from relative comparison and cohorts',async()=>{
  const {experimentScenario}=await import('./benchmark-repeatability');
  const native:Run={...base,settings:{...base.settings,scenario:'stress'}};
  expect(experimentScenario(native)).toBe('stress');
  expect(sameRequestPlan(native,base)).toBe(false);
  expect(sameRequestPlan(native,native)).toBe(false);
  expect(completeEvidence(native)).toBe(false);
  expect(repetitionCohort(native,[base,native])).toEqual([]);
  expect(repeatedMetrics([native,native],english)).toEqual([]);
});

it('does not pool latency measurements with different database buffer configurations',()=>{
  const d={profile_count:10000,database_bytes:126*1048576,shared_buffers_bytes:128*1048576,buffers_to_database_ratio:128/126};
  const known:Run={...base,settings:{...base.settings,profile_count:10000},database:d};
  const smaller:Run={...known,database:{...d,shared_buffers_bytes:32*1048576,buffers_to_database_ratio:32/126}};
  const larger:Run={...known,settings:{...known.settings,profile_count:100000},database:{...d,profile_count:100000}};
  expect(sameRequestPlan(known,smaller)).toBe(true);
  expect(sameRecordedConditions(known,smaller)).toBe(false);
  expect(sameRecordedConditions(known,known)).toBe(true);
  expect(sameRecordedConditions(known,base)).toBe(false);
  expect(sameRequestPlan(known,larger)).toBe(false);
});
