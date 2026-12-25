import {describe,expect,it} from 'vitest';
import {renderToStaticMarkup} from 'react-dom/server';
import {CockpitInstrument,cockpitData} from './benchmark-cockpit';
import type {Run,Result} from './benchmark';
import {english,I18nProvider} from './i18n';
import {stressPreset,type StressStats} from './benchmark-stress-types';
const draft:Run={state:'idle',phase:'idle',completed:0,total:0,results:[],settings:{scenario:'read',view:'overview',requests:300,rps:100,concurrency:8,seed:42}};
const row:Result={mode:'direct',requests:300,success:300,errors:0,duration_ms:3000,rps:100,p50_ms:1,p95_ms:4,p99_ms:8,db_selects:300,pg_selects:300,hits:0,misses:0,hit_rate:0};
const stats:StressStats={target_rps:200,scheduled:200,started:180,success:170,errors:5,cancelled:5,dropped:20,not_scheduled:0,completed_rps:180,success_rps:170,p50_ms:1,p95_ms:3,p99_ms:8,misses:0};
describe('cockpit evidence',()=>{
  it('keeps draft targets separate from absent or previous-scenario observations',()=>{
    const old:Run={...draft,state:'done',phase:'done',results:[row]};
    const idle=cockpitData('read',old,draft,true,english);
    expect(idle.faces.map(f=>f.actual)).toEqual([undefined,undefined]);
    expect(idle.faces[0].target).toBe(100);
    expect(idle.stages[0]?.state).toBe('active');
    expect(cockpitData('replication',old,draft,false,english).faces.map(f=>f.actual)).toEqual([undefined,undefined]);
    const markup=renderToStaticMarkup(<I18nProvider initialLang="ru"><CockpitInstrument scenario="read" draft={draft} starting={false}/></I18nProvider>);
    expect(markup).toContain('цель / факт');
    expect(markup).not.toContain('cockpit-dial-fill');
  });
  it('shows HTTP completion rate and response-header select rate independently during reads',()=>{
    const run:Run={...draft,state:'running',phase:'cold',results:[row],live:{mode:'cold',completed:60,success:55,errors:5,rps:50,elapsed_ms:1200,p95_ms:11,db_selects:12,hits:43,misses:12}};
    const measured=cockpitData('read',run,draft,false,english);
    expect(measured.faces[0].actual).toBe(50);
    expect(measured.faces[1].actual).toBe(10);
    expect(measured.faces[1].title).toBe('App SELECT/s');
    expect(measured.stages.find(s=>s.id==='direct')?.state).toBe('done');
    expect(measured.stages.find(s=>s.id==='cold')?.state).toBe('active');
    const changed=cockpitData('read',{...run,phase:'warm',live:undefined},draft,false,english);
    expect(changed.faces.map(f=>f.actual)).toEqual([undefined,undefined]);
  });
  it('does not present a cancelled/errored measurement as completed or mix historical PG observations',()=>{
    const run:Run={...draft,state:'cancelled',phase:'cold',results:[row]};
    const measured=cockpitData('read',run,draft,false,english);
    expect(measured.faces[1].actual).toBe(100);
    expect(measured.faces[1].title).toBe('PG SELECT/s');
    expect(measured.stages.find(s=>s.id==='cold')?.state).toBe('stopped');
    expect(measured.stages.find(s=>s.id==='finish')?.state).toBe('stopped');
    const failed=cockpitData('read',{...run,state:'error',results:[{...row,errors:1}]},draft,false,english);
    expect(failed.stages.find(s=>s.id==='direct')?.state).toBe('issue');
  });
  it('uses two independent native targets, successful RPS, actual dropped counts and distinct stages',()=>{
    const native:Run={...draft,settings:{...draft.settings,scenario:'stress',stress:{...stressPreset('smoke','a'),duration_sec:1}},state:'running',phase:'stress',completed:220,total:220,stress:{protocol:'native',write_region:'a',read_regions:['a'],prepare_ms:100,elapsed_ms:1020,offered_ms:1000,read:stats,write:{...stats,target_rps:20,scheduled:20,started:20,success:20,errors:0,cancelled:0,dropped:0,completed_rps:19.61,success_rps:19.61},windows:[]}};
    const measured=cockpitData('stress',native,draft,false,english);
    expect(measured.faces.map(f=>[f.title,f.target,f.actual])).toEqual([['Read · GET',200,170],['Write · PUT',20,19.61]]);
    expect(measured.faces[0].facts.find(f=>f.label==='Dropped')?.value).toBe(20);
    expect(measured.stages.find(s=>s.id==='offered')?.state).toBe('done');
    expect(measured.stages.find(s=>s.id==='drain')?.state).toBe('active');
    const complete=cockpitData('stress',{...native,state:'done',phase:'done'},draft,false,english);
    expect(complete.stages.find(s=>s.id==='drain')?.state).toBe('done');
  });
  it('uses master ACK and expected local deliveries rather than a fictitious read/write RPS for replication',()=>{
    const replication:Run={...draft,settings:{...draft.settings,scenario:'replication',requests:5},state:'running',phase:'replication',topology:{ready:true,revision:1,partition_count:1,regions:[{id:'a',role:'master',gateways:[],partitions:[]},{id:'b',role:'slave',gateways:[],partitions:[]},{id:'c',role:'slave',gateways:[],partitions:[]}]},write_ack:{attempted:3,success:3,errors:0,p50_ms:1,p95_ms:2,p99_ms:4},replication_results:[{region:'b',attempted:3,delivered:3,mismatches:0,timeouts:0,p50_ms:2,p95_ms:4,p99_ms:5},{region:'c',attempted:3,delivered:2,mismatches:1,timeouts:0,p50_ms:2,p95_ms:6,p99_ms:7}]};
    const measured=cockpitData('replication',replication,draft,false,english);
    expect(measured.faces.map(f=>[f.actual,f.target,f.unit])).toEqual([[3,5,'writes'],[5,10,'deliveries']]);
    expect(measured.faces[1].facts[0]?.value).toBe(6);
    expect(measured.faces[1].note).toContain('5 × 2');
    // Do not retrofit a historical run with the current deployment's region count.
    const unknown=cockpitData('replication',{...replication,topology:undefined},{...draft,topology:replication.topology},false,english);
    expect(unknown.faces[1].target).toBeUndefined();expect(unknown.faces[1].note).not.toContain('×');
    expect(measured.stages.find(s=>s.id==='delivery')?.state).toBe('active');
    const complete=cockpitData('replication',{...replication,state:'done',phase:'done',replication_results:replication.replication_results!.map(r=>({...r,attempted:5,delivered:r.region==='c'?4:5}))},draft,false,english);
    expect(complete.stages.find(s=>s.id==='delivery')?.state).toBe('issue');
  });
});
