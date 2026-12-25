import { MemoryRouter } from 'react-router';
import { plottedValue, axisLimit, gaugeReading } from './benchmark-plot';
import { I18nProvider } from './i18n';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import { BenchmarkMonitor, BenchmarkPage, BenchmarkResults, resultWarnings, localNetwork, networkPresets, selectedPreset, selectedReplicationPreset, validNetwork, validReplicationNetwork, NetworkDiagram } from './benchmark';
import type { Result } from './benchmark';
const direct: Result = { mode: 'direct', requests: 100, success: 100, errors: 0, duration_ms: 1000, rps: 100, p50_ms: 2, p95_ms: 3, p99_ms: 4, db_selects: 100, pg_selects: 100, hits: 0, misses: 0, hit_rate: 0 };
const warm: Result = { ...direct, mode: 'warm', p95_ms: 4, db_selects: 0, pg_selects: 0, hits: 100, hit_rate: 1 };
describe('cache benchmark', () => {
  it('renders actual database savings without promising faster latency', () => {
    const html = renderToStaticMarkup(<BenchmarkResults results={[direct, warm]} />);
    expect(html).toContain('100.0%');
    expect(html).toContain('Warm cache was not faster');
    expect(html).toContain('PostgreSQL SELECTs');
    expect(html).toContain('Cold cache');
  });
  it('surfaces incomplete measurements and database counter mismatch', () => {
    const warnings = resultWarnings([{ ...warm, pg_selects: 3, success: 90, errors: 10 }]);
    expect(warnings).toHaveLength(2);
    expect(warnings[0]).toContain('failed');
    expect(warnings[1]).toContain('differs');
  });
  it('explains observed warm misses without asserting their cause', () => {
    const warnings=resultWarnings([direct,{...warm,hits:90,misses:10,db_selects:10,pg_selects:10}]);
    expect(warnings.some(w=>w.includes('warm replay still had cache misses'))).toBe(true);
  });
  it('does not make claims before any recorded phase', () => {
    const html = renderToStaticMarkup(<BenchmarkResults results={[]} />);
    expect(html).toContain('No completed phases');
    expect(html).not.toContain('fewer PostgreSQL SELECTs');
  });
});

it('offers the two real workload views, including basic profile for single index reads', () => {
  const html = renderToStaticMarkup(<MemoryRouter><BenchmarkPage config={{ benchmark_enabled: true, profile: 'demo', regions: [], grafana: '', version: 'test', write_enabled: false, docker_writes: false, image: '', network: '' }} /></MemoryRouter>);
  expect(html).toContain('Profile overview');
  expect(html).toContain('Basic profile');
  expect(html).toContain('without artificial delays');
});

it('localizes result labels and warnings in Russian without altering the data', () => {
  const html = renderToStaticMarkup(<I18nProvider initialLang="ru"><BenchmarkResults results={[direct, warm]} /></I18nProvider>);
  expect(html).toContain('Результаты измерений');
  expect(html).toContain('Прогретый кэш не быстрее');
  expect(html).toContain('100,0%');
  expect(html).not.toContain('Measured results');
});
const settings = { requests: 100, concurrency: 8, rps: 200, seed: 42, view: 'overview' as const };
it('does not present warmup progress as observed latency or throughput', () => {
  const html = renderToStaticMarkup(<BenchmarkMonitor run={{ state: 'running', phase: 'warming_db', settings, completed: 8, total: 330, results: [] }} />);
  expect(html).toContain('Preparing database');
  expect(html).toContain('No latency measured yet');
  expect(html).not.toContain('data-state="live"');
  expect(html).not.toContain('class="band-fill"');
});
it('shows observed live metrics, then signed changes even when latency gets worse', () => {
  const html = renderToStaticMarkup(<BenchmarkMonitor run={{ state: 'running', phase: 'direct', settings, completed: 40, total: 330, results: [], live: { mode:'direct', completed: 10, success: 10, errors: 0, elapsed_ms: 100, rps: 100, p95_ms: 2.45 } }} />);
  expect(html).toContain('data-state="live"');
  expect(html).toContain('100.0');
  expect(html).toContain('2.45 ms');
  expect(html).not.toContain('class="band-mark p99"');
  const final = renderToStaticMarkup(<BenchmarkMonitor run={{ topology_status:'matched', state: 'done', phase: 'done', settings, completed: 330, total: 330, results: [direct,{...direct,mode:'cold'},warm] }} />);
  expect(final).toContain('Comparison complete');
  expect(final).toContain('+33.3%');
  expect(final).toContain('−100.0%');
  expect(final).toContain('4.00 ms');
});

it('matches only exact presets and rejects fractional or out of bounds RTT', () => {
  expect(selectedPreset(networkPresets.remote_db)).toBe('remote_db');
  expect(selectedPreset({...localNetwork, db_rtt_ms: 23})).toBe('custom');
  expect(validNetwork({...localNetwork, client_rtt_ms:201})).toBe(false);
  expect(validNetwork({...localNetwork, client_rtt_ms:0.5})).toBe(false);
  expect(validReplicationNetwork({...localNetwork,client_rtt_ms:NaN,replication_rtt_ms:{b:40}})).toBe(true);
  expect(validReplicationNetwork({...localNetwork,replication_rtt_ms:{b:201}})).toBe(false);
  expect(selectedReplicationPreset({...networkPresets.remote_db,replication_rtt_ms:{b:40,c:40}},['b','c'])).toBe('regional');
  expect(selectedReplicationPreset({...networkPresets.remote_db,replication_rtt_ms:{b:40,c:160}},['b','c'])).toBe('custom');
});
it('does not illuminate unobserved database/cache paths or show flow while idle', () => {
  const idle=renderToStaticMarkup(<NetworkDiagram network={localNetwork} change={()=>undefined}/>);
  expect(idle).not.toContain('benchmark-packet');
  const run={state:'running' as const, phase:'warm', settings, completed:100,total:330,results:[],live:{mode:'warm' as const,completed:10,success:10,errors:0,elapsed_ms:100,rps:100,p95_ms:1,hits:10,misses:0,db_selects:0}};
  const measured=renderToStaticMarkup(<NetworkDiagram network={localNetwork} change={()=>undefined} run={run}/>);
  expect(measured).toContain('traffic" data-link="client_rtt_ms"');
  expect(measured).toContain('traffic" data-link="cache_rtt_ms"');
  expect(measured).not.toContain('traffic" data-link="db_rtt_ms"');
  const directMeasured=renderToStaticMarkup(<NetworkDiagram network={localNetwork} change={()=>undefined} run={{...run,phase:'direct',live:{...run.live,mode:'direct',hits:0,db_selects:10}}}/>);
  expect(directMeasured).not.toContain('traffic" data-link="cache_rtt_ms"');
  expect(directMeasured).toContain('traffic" data-link="db_rtt_ms"');
});

it('compares per-success SQL rates during a phase instead of unequal raw totals', () => {
  const live={mode:'cold' as const, completed:20,success:20,errors:0,elapsed_ms:1000,rps:20,p95_ms:4,hits:15,misses:5,db_selects:5};
  expect(plottedValue('sql',{mode:'cold',live})).toBe(25);
  expect(plottedValue('hits',{mode:'cold',live})).toBe(75);
  expect(plottedValue('qps',{mode:'cold',live})).toBeUndefined();
  expect(plottedValue('qps',{mode:'direct',final:direct})).toBe(100);
  const html=renderToStaticMarkup(<BenchmarkMonitor run={{state:'running',phase:'cold',settings,completed:120,total:330,results:[direct],live}}/>);
  expect(html).toContain('−75.0%');
  expect(html).toContain('Preliminary');
  expect(plottedValue('sql',{mode:'cold',live:{...live,errors:1}})).toBeUndefined();
  expect(plottedValue('sql',{mode:'direct',final:{...direct,pg_selects:2}})).toBeUndefined();
  expect(plottedValue('hits',{mode:'direct',final:direct})).toBeUndefined();
  expect(plottedValue('latency',{mode:'cold',live:{...live,success:0}})).toBeUndefined();
  expect(plottedValue('errors',{mode:'warm',final:warm})).toBe(0);
  expect(plottedValue('rps',{mode:'cold'})).toBeUndefined();
});
it('keeps phase means and percentiles on a shared zero-based axis',()=>{
  expect(axisLimit(2.44)).toBe(2.5);
  expect(axisLimit(69)).toBe(100);
  expect(axisLimit(0)).toBe(1);
});

it('displays the speedometer using only the actual rate for the active measured phase',()=>{
  const base={state:'running' as const,phase:'warming_db',settings,completed:3,total:330,results:[direct]};
  expect(gaugeReading(base).measured).toBeUndefined();
  expect(gaugeReading({...base,phase:'cold'}).measured).toBeUndefined();
  const live={mode:'cold' as const,completed:30,success:30,errors:0,elapsed_ms:100,rps:301,p95_ms:4};
  const run={...base,phase:'cold',live};
  expect(gaugeReading(run)).toMatchObject({measured:301,target:200,max:500,mode:'cold',live:true});
  expect(gaugeReading({...run,live:{...live,completed:0}}).measured).toBeUndefined();
  expect(gaugeReading(run,true).measured).toBeUndefined();
  expect(gaugeReading({...run,state:'done',results:[direct,warm]})).toMatchObject({measured:warm.rps,mode:'warm',live:false,final:true});
  const html=renderToStaticMarkup(<BenchmarkMonitor run={run}/>);
  expect(html).toContain('301.0');
  expect(html).toContain('benchmark-needle');
  expect(html).toContain('Live phase average');
});

it('sets the unlimited gauge scale from observed throughput with no synthetic target',()=>{
  const maximum={...settings,rate_mode:'unlimited' as const,rps:0};
  const idle={state:'running' as const,phase:'warming_db',settings:maximum,completed:0,total:330,results:[]};
  expect(gaugeReading(idle)).toMatchObject({unlimited:true,scaleKnown:false});
  expect(gaugeReading(idle).target).toBeUndefined();
  const live={mode:'direct' as const,completed:100,success:100,errors:0,elapsed_ms:50,rps:2000,p95_ms:4};
  const run={...idle,phase:'direct',live};
  expect(gaugeReading(run)).toMatchObject({measured:2000,max:2000,scaleKnown:true});
  const html=renderToStaticMarkup(<BenchmarkMonitor run={run}/>);
  expect(html).toContain('Unlimited RPS');
  expect(html).not.toContain('rps-target');
  expect(html).toContain('2,000.0');
});

it('reports all three gauge phases from observed data and marks missing phases pending',()=>{
  const live={mode:'cold' as const,completed:20,success:20,errors:0,elapsed_ms:1000,rps:20,p95_ms:4};
  const html=renderToStaticMarkup(<BenchmarkMonitor run={{state:'running',phase:'cold',settings,completed:120,total:330,results:[direct],live}}/>);
  expect(html).toContain('data-state="measured"');
  expect(html).toContain('data-state="active"');
  expect(html).toContain('data-state="waiting"');
  expect(html).toContain('20 / 100');
  expect(html).toContain('100 / 100');
});

import { validShape, topologyCommand, ClusterDiagram } from './benchmark-topology';

it('limits the local topology and only renders actual regions from the snapshot',()=>{
  expect(validShape({regions:4,partitions:4,replicas:3,gateways:1})).toBe(false);
  expect(validShape({regions:2,partitions:2,replicas:3,gateways:2})).toBe(true);
  expect(topologyCommand({regions:3,partitions:2,replicas:1,gateways:2})).toContain('--regions 3 --partitions 2 --replicas 1 --gateways 2');
  const topo={ready:true,revision:1,partition_count:1,replication_targets:['region-b'],regions:[{id:'region-a',role:'master',gateways:[{id:'gw-a',ready:true}],partitions:[{id:0,group_id:'a',leader:'a1',replicas:[{id:'a1',ready:true}]}]},{id:'region-b',role:'slave',gateways:[{id:'gw-b',ready:true}],partitions:[{id:0,group_id:'b',leader:'b1',replicas:[{id:'b1',ready:true}]}]}]};
  const html=renderToStaticMarkup(<ClusterDiagram topology={topo} delays={{'region-b':81}} change={()=>undefined}/>);
  expect(html).toContain('region-b');
  expect(html).not.toContain('region-c');
  expect(html).toContain('value="81"');
  expect(html).toContain('gw-b');
  expect(validNetwork({...localNetwork,replication_rtt_ms:{'region-b':201}})).toBe(false);
  expect(validNetwork({...localNetwork,replication_rtt_ms:{'region-b':17}})).toBe(true);
});

import { CacheTopologyBlock, replicationFactor, TopologyBlueprint, liveShape } from './benchmark-topology';

it('makes the cache endpoint an accessible navigator with real region counts',()=>{
  const topology={ready:true,revision:7,partition_count:1,replication_targets:['region-b'],regions:[{id:'region-a',role:'master',gateways:[{id:'gw-1',ready:true},{id:'gw-2',ready:true}],partitions:[{id:0,group_id:'a',leader:'a1',replicas:[{id:'a1',ready:true},{id:'a2',ready:true},{id:'a3',ready:true}]}]},{id:'region-b',role:'slave',gateways:[{id:'gw-b',ready:true}],partitions:[{id:0,group_id:'b',leader:'b1',replicas:[{id:'b1',ready:true}]}]}]};
  expect(replicationFactor(topology.regions[0]!)).toBe('3');
  const html=renderToStaticMarkup(<CacheTopologyBlock topology={topology} delays={{'region-b':81}} change={()=>undefined}/>);
  expect(html).toContain('aria-haspopup="dialog"');
  expect(html).toContain('cache-node-region');
  expect(html).toContain('2 GW · 1 sh. · RF3');
  expect(html).toContain('+81 ms');
  expect(html).toContain('region-b');
  expect(html).not.toContain('region-c');
});

describe('observed window series', () => {
  it('uses step segments and gaps instead of inventing missing latency', async () => {
    const { timelinePath, timelineValue, PhaseTimeline } = await import('./benchmark-timeline');
    const base={completed:1,success:1,errors:0,rps:1,p95_ms:4,hits:1,misses:0,response_selects:0};
    const series={mode:'warm' as const,interval_ms:1000,partial:false,windows:[
      {...base,start_ms:0,end_ms:1000},
      {...base,start_ms:1000,end_ms:2000,completed:0,success:0,rps:0,p95_ms:undefined},
      {...base,start_ms:2000,end_ms:2500,p95_ms:2,rps:2}
    ]};
    expect(timelinePath(series,'latency',2500,4)).toBe('M 0.00 0.00 H 400.00 M 800.00 90.00 H 1000.00');
    expect(timelineValue('qps',series.windows[0]!,'warm')).toBeUndefined();
    expect(timelineValue('latency',series.windows[1]!,'warm')).toBeUndefined();
    expect(timelineValue('rps',series.windows[1]!,'warm')).toBe(0);
    const html = renderToStaticMarkup(<I18nProvider initialLang="ru"><PhaseTimeline series={[series]} metric="latency"/></I18nProvider>);
    expect(html).toContain('Динамика замеров');
    expect(html).toContain('data-interval-count="3"');
    expect(html).toContain('aria-valuetext');
    const pg = renderToStaticMarkup(<PhaseTimeline series={[series]} metric="qps"/>);
    expect(pg).toContain('phase boundaries');
    expect(pg).not.toContain('timeline-line');
  });
});

it('records each write and distinguishes failed ACK, mismatch, timeout, and pending', async ()=>{
  const {traceCell,ReplicationTrace}=await import('./benchmark-replication-trace');
  const write={number:1,ack_ok:true,ack_ms:.7,deliveries:[{region:'region-b',state:'delivered' as const,observed_ms:25},{region:'region-c',state:'mismatch' as const}]};
  expect(traceCell(write,'region-b')).toEqual({state:'delivered',ms:25});
  expect(traceCell(write,'region-c').state).toBe('mismatch');
  expect(traceCell(write,'region-d').state).toBe('not_attempted');
  expect(traceCell(undefined).state).toBe('pending');
  expect(traceCell({...write,ack_ok:false}).state).toBe('ack_failed');
  const html=renderToStaticMarkup(<MemoryRouter><I18nProvider initialLang="ru"><ReplicationTrace run={{state:'running',phase:'replication',completed:1,total:2,settings:{...settings,scenario:'replication',requests:2},results:[],write_observations:[write]}}/></I18nProvider></MemoryRouter>);
  expect(html).toContain('Ход отдельных записей');
  expect(html).toContain('data-state="mismatch"');
  expect(html).toContain('25,00');
  expect(html).toContain('data-state="pending"');
});

it('shows cancelled progress and permits exporting an incomplete measured run',()=>{
  const stopped={id:'a'.repeat(32),state:'cancelled' as const,phase:'direct',cancel_requested:true,settings,completed:8,total:330,results:[],series:[{
    mode:'direct' as const,interval_ms:1000,partial:true,windows:[{start_ms:0,end_ms:500,completed:8,success:8,errors:0,rps:16,p95_ms:2,hits:0,misses:0,response_selects:8}]
  }]};
  const monitor=renderToStaticMarkup(<BenchmarkMonitor run={stopped}/>);
  expect(monitor).toContain('Run stopped');
  expect(monitor).toContain('data-state="stopped"');
  expect(monitor).toContain('Partial');
  const results=renderToStaticMarkup(<BenchmarkResults results={[]} run={stopped}/>);
  expect(results).toContain('Download run JSON');
  expect(results).toContain('No completed phases');
});

describe('run journal comparison',()=>{
  const cold={...direct,mode:'cold' as const};
  const plan={trace_version:'pcg-profile-id-v1',access_pattern:'hot' as const,requests:100,unique_profiles:80,repeat_requests:20,hot_requests:80,trace_sha256:'0123456789abcdef'.repeat(4)};
  const baseRun={id:'a'.repeat(32),topology_status:'matched' as const,state:'done' as const,phase:'done',completed:330,total:330,settings,results:[direct,cold,warm],workload_plan:plan};
  it('only calculates relative changes for matching complete request plans',async()=>{
    const {sameRequestPlan,RunComparison}=await import('./benchmark-history');
    const checks=['applied','prepared','after_direct','after_cold','before_cleanup','cleared'].map((stage,i)=>({stage,status:'matched' as const,observed_at:new Date(1760000000000+i*1000).toISOString(),verified_proxies:3}));
    const remote={...baseRun,network_checks:checks,id:'b'.repeat(32),settings:{...settings,network:{...localNetwork,db_rtt_ms:60}},results:[direct,cold,{...warm,p95_ms:2}]};
    expect(sameRequestPlan(baseRun,remote)).toBe(true);
    expect(sameRequestPlan(baseRun,{...remote,settings:{...remote.settings,seed:43}})).toBe(false);
    const markup=renderToStaticMarkup(<RunComparison selected={baseRun} comparison={remote}/>);
    expect(markup).toContain('+100%');
    const unverified=renderToStaticMarkup(<RunComparison selected={baseRun} comparison={{...remote,network_checks:undefined}}/>);
    expect(unverified).not.toContain('+100%');expect(unverified).toContain('incomplete or invalid');
    const mismatched=renderToStaticMarkup(<RunComparison selected={baseRun} comparison={{...remote,settings:{...remote.settings,seed:43}}}/>);
    expect(mismatched).toContain('Different or unverified request plans');
    expect(mismatched).not.toContain('+100%');
    const cancelled=renderToStaticMarkup(<RunComparison selected={{...baseRun,state:'cancelled'}} comparison={remote}/>);
    expect(cancelled).toContain('incomplete or invalid');
    expect(cancelled).not.toContain('+100%');
  });
});

it('distinguishes the untimed control path from the measured HTTP path',()=>{
  const html=renderToStaticMarkup(<NetworkDiagram network={localNetwork} change={()=>undefined}/>);
  expect(html).toContain('Run control path');
  expect(html).toContain('Not timed');
  expect(html).toContain('Console API');
  expect(html).toContain('Measured HTTP path');
  expect(html).toContain('Load generator');
  expect(html).not.toContain('benchmark-packet-track');
  const write=renderToStaticMarkup(<NetworkDiagram network={localNetwork} scenario="replication" change={()=>undefined}/>);
  expect(write).toContain('HTTP path · inactive');
  expect(write).toContain('LocalOnly GET');
  expect(write).toContain('Storage leader · Outbox / Sender');
  expect(write).toContain('Storage leaders · Receiver');
  expect(write).toContain('not through Gateway');
  expect(write).toContain('Topology &amp; settings');
  expect(write).not.toContain('data-disabled=');
});
it('renders a bounded draft separately from the deployed topology and calculates Raft majority',()=>{
  const shape={regions:2,partitions:2,replicas:3,gateways:1};
  const html=renderToStaticMarkup(<TopologyBlueprint shape={shape}/>);
  expect(html).toContain('Not deployed');
  expect((html.match(/class="blueprint-region"/g)??[]).length).toBe(2);
  expect((html.match(/class="blueprint-shard"/g)??[]).length).toBe(4);
  expect(html).toContain('Raft majority <b>2/3</b>');
  expect(html).not.toContain('Ready');
  const invalid=renderToStaticMarkup(<TopologyBlueprint shape={{regions:4,partitions:4,replicas:3,gateways:1}}/>);
  expect(invalid).not.toContain('class="blueprint-region"');
  const topo={ready:true,revision:1,partition_count:1,replication_targets:['region-b'],regions:[{id:'region-a',role:'master',gateways:[{id:'gw-a',ready:true}],partitions:[{id:0,group_id:'a',leader:'a1',replicas:[{id:'a1',ready:true}]}]},{id:'region-b',role:'slave',gateways:[{id:'gw-b',ready:true}],partitions:[{id:0,group_id:'b',leader:'b1',replicas:[{id:'b1',ready:true}]}]}]};
  expect(liveShape(topo)).toEqual({regions:2,partitions:1,replicas:1,gateways:1});
  expect(liveShape({...topo,regions:[...topo.regions,{...topo.regions[1]!,id:'region-c',gateways:[]}]})).toBeUndefined();
  expect(liveShape({...topo,regions:topo.regions.map(r=>({...r,partitions:r.partitions.map(p=>({...p,replicas:p.replicas.map(rep=>({...rep,role:'learner'}))}))}))})).toBeUndefined();
});

it('keeps planned shard coverage separate from actual verified storage routes',async()=>{
  const {shardCoverage,ReplicationTrace,traceCell}=await import('./benchmark-replication-trace');
  const topology={ready:true,revision:1,partition_count:2,routing_mode:'fixed' as const,regions:[
    {id:'region-a',role:'master',gateways:[],partitions:[]},
    {id:'region-b',role:'slave',gateways:[],partitions:[]},
    {id:'region-c',role:'slave',gateways:[],partitions:[]},
  ]};
  const run={state:'running' as const,phase:'replication',completed:2,total:5,settings:{...settings,scenario:'replication' as const,requests:5},results:[],topology,
    replication_plan:{protocol:'route-observation-v2',shard_strategy:'fixed_round_robin',connect_ms:1.5,poll_interval_ms:20,slave_deadline_ms:5000},
    write_observations:[
      {number:1,partition_id:0,ack_ok:true,ack_ms:.7,ack_instance:'region-a-s0-n1',ack_revision:'1',deliveries:[
        {region:'region-b',state:'delivered' as const,observed_ms:25,instance:'region-b-s0-n1',revision:'1',probe_attempts:2},
        {region:'region-c',state:'delivered' as const,observed_ms:35,instance:'region-c-s0-n1',revision:'1',probe_attempts:2},
      ]},
      {number:2,partition_id:1,ack_ok:true,ack_ms:.8,ack_instance:'region-a-s1-n1',ack_revision:'1',deliveries:[
        {region:'region-b',state:'delivered' as const,observed_ms:30,instance:'region-b-s1-n1',revision:'1',probe_attempts:2},
        {region:'region-c',state:'cancelled' as const,probe_attempts:1,reason:'cancelled'},
      ]},
    ]};
  expect(shardCoverage(run)).toEqual([{shard:0,planned:3,attempted:1,confirmed:1,latest:1},{shard:1,planned:2,attempted:1,confirmed:0,latest:2}]);
  expect(shardCoverage({...run,replication_plan:{...run.replication_plan,shard_strategy:'unconstrained'}})).toEqual([]);
  expect(traceCell(run.write_observations[1],'region-c').state).toBe('cancelled');
  const html=renderToStaticMarkup(<MemoryRouter><I18nProvider initialLang="ru"><ReplicationTrace run={run}/></I18nProvider></MemoryRouter>);
  expect(html).toContain('Покрытие шардов');
  expect(html).toContain('region-a-s1-n1');
  expect(html).toContain('region-b-s1-n1');
  expect(html).toContain('data-state="cancelled"');
  expect(html).toContain('Локальных GET');
  expect(html).not.toContain('region-c-s1-n1');
  const {sameRequestPlan}=await import('./benchmark-history');
  expect(sameRequestPlan(run,{...run,replication_plan:undefined})).toBe(false);
  expect(sameRequestPlan(run,{...run,topology:{...topology,partition_count:4}})).toBe(false);
  expect(sameRequestPlan(run,run)).toBe(true);
});

it('displays the exact planned trace without claiming cache hits, and protects cross-run comparisons',async()=>{
  const {WorkloadPlanSummary}=await import('./benchmark-workload');
  const {sameRequestPlan}=await import('./benchmark-history');
  const plan={trace_version:'pcg-profile-id-v1',access_pattern:'distinct' as const,requests:100,unique_profiles:100,repeat_requests:0,hot_requests:1,trace_sha256:'0123456789abcdef'.repeat(4)};
  const html=renderToStaticMarkup(<I18nProvider initialLang="ru"><WorkloadPlanSummary plan={plan} active/></I18nProvider>);
  expect(html).toContain('Зафиксированный план');
  expect(html).toContain('Без повторов');
  expect(html).toContain('100');
  expect(html).toContain(plan.trace_sha256);
  expect(html).toContain('а не прогноз или замер попаданий');
  const run={state:'done' as const,phase:'done',completed:400,total:400,settings:{...settings,access_pattern:'distinct' as const},results:[direct,warm],workload_plan:plan};
  expect(sameRequestPlan(run,run)).toBe(true);
  expect(sameRequestPlan(run,{...run,settings:{...run.settings,access_pattern:'uniform'}})).toBe(false);
  expect(sameRequestPlan(run,{...run,workload_plan:{...plan,trace_sha256:'f'.repeat(64)}})).toBe(false);
  expect(sameRequestPlan(run,{...run,workload_plan:undefined})).toBe(false);
});

it('distinguishes measured database effort from missing, reset, and invalid SQL counters',async()=>{
  const {PGWorkPanel,pgWorkValue}=await import('./benchmark-pgwork');
  const work={execution_ms:75,shared_blks_hit:1200,shared_blks_read:20,rows:100,temp_blks_read:0,temp_blks_written:0};
  const zero={execution_ms:0,shared_blks_hit:0,shared_blks_read:0,rows:0,temp_blks_read:0,temp_blks_written:0};
  const a={...direct,pg_work:work};
  const b={...warm,pg_work:zero};
  expect(pgWorkValue(a,'execution')).toBe(75);
  expect(pgWorkValue(a,'buffers')).toBe(1220);
  expect(pgWorkValue(b,'execution')).toBe(0);
  expect(pgWorkValue(direct,'execution')).toBeUndefined();
  expect(pgWorkValue({...a,success:99,errors:1},'execution')).toBeUndefined();
  expect(pgWorkValue({...a,pg_work_issue:'reset_or_eviction'},'execution')).toBeUndefined();
  expect(pgWorkValue({...a,db_selects:99},'buffers')).toBeUndefined();
  const panel=renderToStaticMarkup(<PGWorkPanel results={[a,{...direct,mode:'cold',pg_work_issue:'reset_or_eviction'},b]}/>);
  expect(panel).toContain('Shared buffer accesses');
  expect(panel).toContain('Statistics reset or statement eviction');
  expect(panel).toContain('not UPDATE, CPU or HTTP latency');
  expect(panel).toContain('data-measured="false"');
  expect(renderToStaticMarkup(<PGWorkPanel results={[direct,warm]}/>)).toBe('');
  const exact=renderToStaticMarkup(<BenchmarkResults results={[a,b]}/>);
  expect(exact).toContain('PG SELECT execution (total ms)');
  expect(exact).toContain('PG shared buffer hits');
  const instrument=renderToStaticMarkup(<BenchmarkMonitor run={{topology_status:'matched',state:'done',phase:'done',settings,completed:330,total:330,results:[a,{...a,mode:'cold'},b]}}/>);
  expect(instrument).toContain('PG SELECT ms / 100');
  expect(instrument).toContain('−100.0%');
});
