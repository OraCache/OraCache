import {describe,expect,it} from 'vitest';
import type { Run, Result } from './benchmark';
import { benchmarkReport as buildReport, canExportReport, reportFilename } from './benchmark-report';

const benchmarkReport=(run:Run,lang:'ru'|'en')=>buildReport(run,lang,JSON.stringify(run,null,2));
const phase=(mode:Result['mode'],p95:number,sql:number):Result=>({mode,requests:100,success:100,errors:0,duration_ms:2000,rps:50,p50_ms:p95/2,p95_ms:p95,p99_ms:p95*2,db_selects:sql,pg_selects:sql,hits:mode==='direct'?0:100-sql,misses:mode==='direct'?0:sql,hit_rate:mode==='direct'?0:(100-sql)/100,pg_work:{execution_ms:sql*2,shared_blks_hit:sql*3,shared_blks_read:0,rows:sql,temp_blks_read:0,temp_blks_written:0}});
const checks=['applied','prepared','after_direct','after_cold','before_cleanup','cleared'].map((stage,i)=>({stage,status:'matched' as const,observed_at:new Date(1760000000000+i*1000).toISOString(),verified_proxies:3}));
const read:Run={topology_status:'matched',network_checks:checks,id:'a'.repeat(32),state:'done',phase:'done',completed:350,total:350,started_at:'2026-12-24T00:00:00Z',finished_at:'2026-12-24T00:00:06Z',settings:{scenario:'read',requests:100,concurrency:8,rps:100,seed:42,view:'overview',network:{client_rtt_ms:4,cache_rtt_ms:4,db_rtt_ms:60}},topology:{ready:true,revision:1,partition_count:1,regions:[{id:'a',role:'master',gateways:[{id:'gw-a',ready:true}],partitions:[{id:0,group_id:'group-a',leader:'a-1',replicas:[{id:'a-1',ready:true,role:'leader'}]}]}]},results:[phase('direct',75,100),phase('cold',82,70),phase('warm',14,0)],workload_plan:{trace_version:'pcg-profile-id-v1',access_pattern:'hot',requests:100,unique_profiles:70,repeat_requests:30,hot_requests:80,trace_sha256:'b'.repeat(64)}};

describe('offline benchmark reports',()=>{
  it('exports actual metrics, exact source record, safe standalone HTML and both languages',()=>{
    const html=benchmarkReport(read,'ru');
    expect(html).toContain('Отчёт о производительности кэша');
    expect(html).toContain('75 → 14 мс');
    expect(html).toContain('100 → 0');
    expect(html).toContain(read.workload_plan!.trace_sha256);
    expect(html).toContain('group-a');
    expect(html).toContain('shared buffers');
    expect(html).toContain('id="raw-record"');
    expect(html).toContain('&quot;pg_selects&quot;: 0');
    expect(html).toContain("default-src 'none'");
    expect(html).not.toContain('<script');
    expect(benchmarkReport(read,'en')).toContain('Cache performance report');
    expect(benchmarkReport(read,'en')).toContain('PG total SELECT execution (ms)');
    expect(benchmarkReport({...read,topology_status:undefined},'en')).toContain('No valid relative comparison');
    expect(benchmarkReport({...read,network_checks:undefined},'en')).toContain('No valid relative comparison');
    expect(reportFilename(read)).toBe('oracache-benchmark-aaaaaaaa.html');
    expect(canExportReport({...read,state:'running'})).toBe(false);
    expect(canExportReport(read)).toBe(true);
  });
  it('does not claim a speedup for a slow cache, incomplete phase, or inconsistent counters',()=>{
    const slower=benchmarkReport({...read,results:[phase('direct',2,100),phase('cold',4,70),phase('warm',3,0)]},'en');
    expect(slower).toContain('Warm cache was not faster at p95');
    expect(slower).toContain('+50%');
    const partial=benchmarkReport({...read,state:'cancelled',results:[phase('direct',75,100)]},'en');
    expect(partial).toContain('No valid relative comparison');
    expect(partial).toContain('Incomplete or inconsistent phase measurements');
    expect(partial).toContain('cancelled');
    const inconsistent=benchmarkReport({...read,results:[phase('direct',75,100),phase('cold',82,70),{...phase('warm',14,0),db_selects:1}]},'en');
    expect(inconsistent).toContain('No valid relative comparison');
    expect(inconsistent).toContain('differs from PostgreSQL observations');
  });
  it('keeps post-ACK observations separate from RTT and escapes untrusted labels and errors',()=>{
    const run:Run={...read,id:'c'.repeat(32),settings:{...read.settings,scenario:'replication',requests:4,concurrency:1,network:{client_rtt_ms:0,cache_rtt_ms:0,db_rtt_ms:0,replication_rtt_ms:{b:40}}},results:null,write_ack:{attempted:4,success:4,errors:0,p50_ms:1,p95_ms:2,p99_ms:2},replication_results:[{region:'b',attempted:4,delivered:4,mismatches:0,timeouts:0,p50_ms:50,p95_ms:80,p99_ms:90}],write_observations:[{number:1,partition_id:0,ack_instance:'a-1',ack_revision:'18446744073709551615',ack_ms:1,ack_ok:true,deliveries:[{region:'b',observed_ms:60,state:'delivered',instance:'b-1',revision:'18446744073709551615',probe_attempts:3}]}],error:'</style><script>alert("unsafe")</script>'};
    const html=benchmarkReport(run,'en');
    expect(html).toContain('Regional delivery report');expect(html).toContain('Post-ACK delivery p95');expect(html).toContain('configured RTT is not that time');
    expect(html).toContain('18446744073709551615');expect(html).toContain('b-1');expect(html).toContain('Individual write evidence');expect(html).toContain('&lt;script&gt;');expect(html).not.toContain('<script>');
    expect(reportFilename(run)).toBe('oracache-replication-cccccccc.html');
  });
});

describe('native gRPC stress reporting',()=>{
  const native:Run={
    ...read,id:'d'.repeat(32),settings:{...read.settings,scenario:'stress',stress:{read_rps:200,write_rps:20,duration_sec:1,read_concurrency:16,write_concurrency:4,read_regions:['a','b'],payload_bytes:128}},
    results:null,workload_plan:undefined,completed:220,total:220,
    stress:{protocol:'native-v1',write_region:'a',read_regions:['a','b'],prepare_ms:81.25,elapsed_ms:1020,offered_ms:1000,
      read:{target_rps:200,scheduled:200,started:195,success:192,errors:3,cancelled:0,dropped:5,not_scheduled:0,completed_rps:191.176,success_rps:188.235,p50_ms:1.12345,p95_ms:3.765432,p99_ms:8.21,misses:2,error_codes:{MISS:2,UNAVAILABLE:1}},
      write:{target_rps:20,scheduled:20,started:20,success:20,errors:0,cancelled:0,dropped:0,not_scheduled:0,completed_rps:19.61,success_rps:19.61,p50_ms:1,p95_ms:2,p99_ms:3,misses:0},
      windows:[{start_ms:0,end_ms:1000,read:{started:195,success:192,errors:3,cancelled:0,dropped:5,p95_ms:3.765432},write:{started:20,success:20,errors:0,cancelled:0,dropped:0,p95_ms:2}}]}};
  it('renders independent measured pools, real counts, elapsed timing and exact source without HTTP comparison',()=>{
    const en=benchmarkReport(native,'en'),ru=benchmarkReport(native,'ru');
    expect(en).toContain('Native gRPC stress report');
    expect(ru).toContain('Отчёт о нагрузке gRPC');
    expect(en).toContain('Successful measured RPS');
    expect(en).toContain('3.765432');
    expect(en).toContain('Not scheduled');
    expect(en).toContain('MISS');
    expect(en).toContain('Recorded measurement windows');
    expect(en).toContain('GET concurrency');
    expect(en).toContain('Read regions used');
    expect(en).not.toContain('Configured additional RTT');
    expect(en).not.toContain('Warm cache was not faster');
    expect(en).not.toContain('Post-ACK delivery p95');
    expect(en).toContain('&quot;stress&quot;');
    expect(reportFilename(native)).toBe('oracache-stress-dddddddd.html');
  });
  it('does not present zero latency for a stream without successful observations',()=>{
    const run:Run={...native,stress:{...native.stress!,write:{...native.stress!.write,success:0,p50_ms:0,p95_ms:0,p99_ms:0}}};
    expect(benchmarkReport(run,'en')).toContain('<th scope="row">p95 ms</th><td>3.765432</td><td>—</td>');
  });
});

describe('Pulse mixed HTTP reports',()=>{
  it('distinguishes planned, sent, successes, skips, PG UPDATE and cache fills/invalidation',()=>{
    const result:Result={...phase('direct',75,38),requests:70,success:70,pulse:{
      read:{sent:38,success:38,errors:0,late:5,capacity:7,p95_ms:1.75},
      write:{sent:32,success:32,errors:0,late:9,capacity:9,p95_ms:12.5},
      ops:{select:38,update:32,get:0,fill:0,invalidate:0},missing:0,
      peak_in_flight:15,limit:256,verified_writes:29,pg_updates:32
    }};
    const run:Run={...read,settings:{...read.settings,pulse:{auto_concurrency:true,write_rps:100}},
      results:[result,{...result,mode:'cold',pulse:{...result.pulse!,ops:{select:38,update:32,get:38,fill:12,invalidate:32}}},{...result,mode:'warm'}]};
    const html=benchmarkReport(run,'en');
    expect(html).toContain('HTTP GET / PUT');
    expect(html).toContain('Successful / planned');
    expect(html).toContain('70 / 100');
    expect(html).toContain('GET sent');
    expect(html).toContain('PUT skipped: capacity');
    expect(html).toContain('PostgreSQL UPDATE');
    expect(html).toContain('Cache fill RPC');
    expect(html).toContain('Cache invalidation RPC');
    expect(html).toContain('No valid relative comparison');
    expect(html).toContain('Automatic · up to 256');
    expect(benchmarkReport(run,'ru')).toContain('Успешные / по плану');
  });
  it('labels successful GET-only, PUT-only and overall mixed p95 without changing the strict gate',()=>{
    const scenario=(readCount:number,writeCount:number):Run=>({...read,settings:{...read.settings,rps:readCount,rate_mode:'fixed',pulse:{auto_concurrency:true,write_rps:writeCount}},results:read.results!.map((base,index)=>{
      const selects=[readCount,Math.floor(readCount/2),0][index]!;
      return {...phase(base.mode,base.p95_ms,selects),pulse:{
        read:{sent:readCount,success:readCount,errors:0,late:0,capacity:0,p95_ms:readCount?base.p95_ms:undefined},
        write:{sent:writeCount,success:writeCount,errors:0,late:0,capacity:0,p95_ms:writeCount?base.p95_ms:undefined},
        ops:{select:selects,update:writeCount,get:readCount,fill:selects,invalidate:writeCount},missing:0,peak_in_flight:5,limit:256,verified_writes:writeCount,pg_updates:writeCount,
      }};
    })});
    const kpi=(html:string)=>html.match(/<div class="kpis"><div>(.*?)<\/div>/)?.[1]??'';
    const reads=kpi(benchmarkReport(scenario(100,0),'ru'));
    expect(reads).toContain('успешные GET</span>');expect(reads).not.toContain('GET и PUT');expect(reads).toContain('-81,3%');
    const writes=kpi(benchmarkReport(scenario(0,100),'ru'));
    expect(writes).toContain('успешные PUT</span>');expect(writes).not.toContain('GET и PUT');expect(writes).toContain('-81,3%');
    const mixed=scenario(80,20);
    const mixedKPI=kpi(benchmarkReport(mixed,'ru'));expect(mixedKPI).toContain('Общий HTTP p95 · GET и PUT');expect(mixedKPI).toContain('успешные GET и PUT');expect(mixedKPI).toContain('-81,3%');
    expect(kpi(benchmarkReport(mixed,'en'))).toContain('Overall HTTP p95 · GET and PUT');
    mixed.results![1]!.pulse!.read.late=1;
    const incomplete=kpi(benchmarkReport(mixed,'ru'));
    expect(incomplete).toContain('Общий HTTP p95 · GET и PUT');expect(incomplete).toContain('Нет валидного относительного сравнения');expect(incomplete).not.toContain('%');
  });

});


it('reports pending warm preparation and raw dependency classes without a relative result',()=>{
 const run:Run={...read,warm_preparation:{status:'pending',wait_ms:500,samples:3,expected_queues:2,first_pending:5,last_pending:1}};
 const html=benchmarkReport(run,'en');expect(html).toContain('No valid relative comparison');expect(html).toContain('Replication queues still had pending work');expect(html).toContain('not proof of cache data residency');expect(html).toContain('<dt>Last pending</dt><dd>1</dd>');
 const op={sent:100,success:99,errors:1,late:0,capacity:0},ops={select:100,update:0,get:100,fill:0,invalidate:0};
 const row={...phase('warm',14,100),errors:1,success:99,pulse:{read:op,write:{sent:0,success:0,errors:0,late:0,capacity:0},ops,missing:1,peak_in_flight:10,limit:32,verified_writes:0,pg_updates:0,accounting:{verified:true,started_read:100,started_write:0,completed_read:100,completed_write:0,failed_read:1,failed_write:0,response_write_errors:0,select_attempts:100,update_attempts:0,ops,dependency_error_version:'dependency-v1',dependency_errors:[{operation:'read' as const,stage:'cache_get',cause:'grpc_deadline_exceeded',count:1}]}}};
 const report=benchmarkReport({...run,settings:{...run.settings,pulse:{auto_concurrency:true,write_rps:0}},results:[row]},'en');expect(report).toContain('Failed server handlers');expect(report).toContain('gRPC deadline exceeded');expect(report).toContain('>1</td>');
});
