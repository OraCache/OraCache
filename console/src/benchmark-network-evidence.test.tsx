import {describe,expect,it} from 'vitest';
import {renderToStaticMarkup} from 'react-dom/server';
import {networkEvidence,networkCheckRows,type NetworkCheck} from './benchmark-network-evidence';
import {NetworkObservations} from './benchmark-network-observations';
import type {Run,Result} from './benchmark';
import {completeEvidence} from './benchmark-repeatability';
import {PhasePlot} from './benchmark-plot';
import {benchmarkReport} from './benchmark-report';
import {english} from './i18n';

const stages=['applied','prepared','after_direct','after_cold','before_cleanup','cleared'];
const checks:NetworkCheck[]=stages.map((stage,i)=>({stage,status:'matched',observed_at:new Date(1760000000000+i*1000).toISOString(),verified_proxies:3}));
const result:Result={mode:'direct',requests:100,success:100,errors:0,duration_ms:1000,rps:100,p50_ms:70,p95_ms:75,p99_ms:80,db_selects:100,pg_selects:100,hits:0,misses:0,hit_rate:0,pg_work:{execution_ms:75,shared_blks_hit:100,shared_blks_read:0,rows:100,temp_blks_read:0,temp_blks_written:0}};
const warm:Result={...result,mode:'warm',p50_ms:8,p95_ms:10,p99_ms:15,db_selects:0,pg_selects:0,hits:100,hit_rate:1,pg_work:{execution_ms:0,shared_blks_hit:0,shared_blks_read:0,rows:0,temp_blks_read:0,temp_blks_written:0}};
const base:Run={topology_status:'matched',id:'a'.repeat(32),state:'done',phase:'done',completed:350,total:350,settings:{scenario:'read',view:'overview',requests:100,concurrency:8,rps:100,seed:42},network_checks:checks,results:[result,{...result,mode:'cold'},warm]};
const deltas=(run:Run)=>renderToStaticMarkup(<PhasePlot run={run}/>).split('<aside class="instrument-comparison">')[1]!.split('</aside>')[0]!;
describe('observed WAN evidence',()=>{
  it('distinguishes all required checks from failure, partial or historical absence',()=>{
    expect(networkEvidence(base)).toBe('verified');
    expect(networkEvidence({...base,network_checks:undefined})).toBe('legacy');
    expect(networkEvidence({...base,network_checks:checks.slice(0,5)})).toBe('partial');
    expect(networkEvidence({...base,network_checks:[...checks.slice(0,5),{...checks[5]!,verified_proxies:4}]})).toBe('partial');
    expect(networkEvidence({...base,network_checks:[checks[0]!,checks[2]!,checks[1]!,...checks.slice(3)]})).toBe('partial');
    expect(networkEvidence({...base,settings:{...base.settings,scenario:'replication'},network_checks:[checks[0]!,checks[4]!,checks[5]!]})).toBe('verified');
    expect(networkCheckRows(base,english)[5]).toContain('After clearing RTT');
    expect(renderToStaticMarkup(<NetworkObservations run={base}/>)).toContain('Verified proxies');
    expect(completeEvidence(base)).toBe(true);
    expect(completeEvidence({...base,network_checks:checks.slice(0,5)})).toBe(false);
  });
  it('keeps observations but suppresses all relative wins when validity is lost',()=>{
    expect(deltas(base)).toContain('data-direction="lower"');
    const invalid:Run[]=[
      {...base,state:'error',error:'network verification failed',network_checks:[...checks.slice(0,4),{...checks[4]!,status:'failed',error:'changed toxic'},checks[5]!]},
      {...base,state:'cancelled'},
      {...base,topology_status:'changed'},
      {...base,topology_status:undefined},
      {...base,network_checks:undefined,settings:{...base.settings,network:{client_rtt_ms:0,cache_rtt_ms:0,db_rtt_ms:60}}},
      {...base,results:[...base.results!.slice(0,2),{...warm,db_selects:1}]},
      {...base,results:[...base.results!.slice(0,2),{...warm,pg_work_issue:'reset_or_eviction'}]},
      {...base,network_checks:checks.slice(0,5)},
    ];
    for(const run of invalid){
      expect(deltas(run)).not.toContain('data-direction="lower"');
      expect(deltas(run)).not.toContain('data-direction="higher"');
      expect(deltas(run)).toContain('absolute readings only');
      expect(benchmarkReport(run,'en',JSON.stringify(run))).toContain('No valid relative comparison');
      expect(completeEvidence(run)).toBe(false);
    }
    const report=benchmarkReport(base,'en',JSON.stringify(base));
    expect(report).toContain('WAN boundaries verified');
    expect(report).toContain('Recorded WAN boundary checks');
    expect(report).toContain('After clearing RTT');
  });
  it('allows preliminary comparison only with a valid completed baseline and live samples',()=>{
    const live:Run={...base,state:'running',phase:'cold',completed:150,network_checks:checks.slice(0,3),results:[result],
      live:{mode:'cold',completed:10,success:10,errors:0,elapsed_ms:100,rps:100,p95_ms:15,db_selects:1}};
    expect(deltas(live)).toContain('Preliminary until final validation');
    expect(deltas(live)).toContain('−80.0%');
    expect(deltas({...live,results:[{...result,pg_selects:99}]})).not.toContain('data-direction="lower"');
    expect(deltas({...live,cancel_requested:true})).not.toContain('data-direction="lower"');
  });
});
