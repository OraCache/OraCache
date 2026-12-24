import {describe,expect,it} from 'vitest';
import type { Run, Result } from './benchmark';
import { benchmarkReport as buildReport, canExportReport, reportFilename } from './benchmark-report';

const benchmarkReport=(run:Run,lang:'ru'|'en')=>buildReport(run,lang,JSON.stringify(run,null,2));
const phase=(mode:Result['mode'],p95:number,sql:number):Result=>({mode,requests:100,success:100,errors:0,duration_ms:2000,rps:50,p50_ms:p95/2,p95_ms:p95,p99_ms:p95*2,db_selects:sql,pg_selects:sql,hits:mode==='direct'?0:100-sql,misses:mode==='direct'?0:sql,hit_rate:mode==='direct'?0:(100-sql)/100,pg_work:{execution_ms:sql*2,shared_blks_hit:sql*3,shared_blks_read:0,rows:sql,temp_blks_read:0,temp_blks_written:0}});
const read:Run={id:'a'.repeat(32),state:'done',phase:'done',completed:350,total:350,started_at:'2026-12-24T00:00:00Z',finished_at:'2026-12-24T00:00:06Z',settings:{scenario:'read',requests:100,concurrency:8,rps:100,seed:42,view:'overview',network:{client_rtt_ms:4,cache_rtt_ms:4,db_rtt_ms:60}},topology:{ready:true,revision:1,partition_count:1,regions:[{id:'a',role:'master',gateways:[{id:'gw-a',ready:true}],partitions:[{id:0,group_id:'group-a',leader:'a-1',replicas:[{id:'a-1',ready:true,role:'leader'}]}]}]},results:[phase('direct',75,100),phase('cold',82,70),phase('warm',14,0)],workload_plan:{trace_version:'pcg-profile-id-v1',access_pattern:'hot',requests:100,unique_profiles:70,repeat_requests:30,hot_requests:80,trace_sha256:'b'.repeat(64)}};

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
