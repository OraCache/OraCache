import {afterEach,describe,expect,it,vi} from 'vitest';
import type {Run,Result} from './benchmark';
import {fetchRecordSet,parseRawRecord,recordBundle} from './benchmark-record-export';
import {recordSetReport,benchmarkReport} from './benchmark-report';
import {recordedTopologyKey} from './benchmark-repeatability';

const phase=(mode:Result['mode'],p95:number,sql:number):Result=>({mode,requests:100,success:100,errors:0,duration_ms:1000,rps:100,p50_ms:p95/2,p95_ms:p95,p99_ms:p95*2,db_selects:sql,pg_selects:sql,hits:mode==='direct'?0:100-sql,misses:mode==='direct'?0:sql,hit_rate:mode==='direct'?0:(100-sql)/100});
const checks=['applied','prepared','after_direct','after_cold','before_cleanup','cleared'].map((stage,i)=>({stage,status:'matched' as const,observed_at:new Date(1760000000000+i*1000).toISOString(),verified_proxies:3}));
const base:Run={topology_status:'matched',network_checks:checks,id:'a'.repeat(32),state:'done',phase:'done',completed:350,total:350,settings:{scenario:'read',view:'overview',requests:100,concurrency:8,rps:100,seed:42,rate_mode:'fixed',access_pattern:'hot',network:{client_rtt_ms:0,cache_rtt_ms:0,db_rtt_ms:60}},
  workload_plan:{trace_version:'pcg-profile-id-v1',access_pattern:'hot',requests:100,unique_profiles:80,repeat_requests:20,hot_requests:80,trace_sha256:'0123456789abcdef'.repeat(4)},
  topology:{ready:true,revision:1,routing_mode:'fixed',partition_count:1,regions:[{id:'a',role:'master',gateways:[{id:'g-a',ready:true}],partitions:[{id:0,group_id:'p-a',leader:'a1',replicas:[{id:'a1',role:'leader',ready:true}]}]}]},
  results:[phase('direct',75,100),phase('cold',80,70),phase('warm',12,0)]};
const withID=(letter:string,warm:number):Run=>({...base,id:letter.repeat(32),results:[phase('direct',75,100),phase('cold',80,70),phase('warm',warm,0)]});
const record=(run:Run)=>parseRawRecord(JSON.stringify(run),run.id!);
afterEach(()=>{vi.unstubAllGlobals();vi.useRealTimers();});

describe('exact raw source archives',()=>{
  it('preserves uint64 decimal tokens and never matches rounded topology revisions',()=>{
    const raw=JSON.stringify(base).replace('"revision":1','"revision":18446744073709551615');
    const exact=parseRawRecord(raw,base.id!);
    expect(exact.raw).toContain('18446744073709551615');
    expect(recordedTopologyKey(exact.run.topology)).toBeUndefined();
    const single=benchmarkReport(exact.run,'en',exact.raw);
    expect(single).toContain('See original JSON');
    expect(single).toContain('18446744073709551615');
    expect(recordBundle('comparison',[exact,record(withID('b',14))])).toContain('18446744073709551615');
    expect(()=>parseRawRecord(raw,'f'.repeat(32))).toThrow('changed');
    expect(()=>parseRawRecord('not-json',base.id!)).toThrow('invalid');
  });
  it('stops on an evicted selected record, never emits a surviving subset',async()=>{
    const b=withID('b',14);
    const progress:number[]=[];
    const fetchMock=vi.fn().mockResolvedValueOnce(new Response(JSON.stringify(base))).mockResolvedValueOnce(new Response('{"error":"evicted"}',{status:404}));
    vi.stubGlobal('fetch',fetchMock);
    await expect(fetchRecordSet([base.id!,b.id!],new AbortController().signal,count=>progress.push(count))).rejects.toThrow('evicted');
    expect(progress).toEqual([1]);
    expect(fetchMock).toHaveBeenCalledTimes(2);
    await expect(fetchRecordSet([base.id!,base.id!],new AbortController().signal)).rejects.toThrow('distinct');
  });
  it('honors bounded Retry-After only for an idempotent rate-limited GET',async()=>{
    vi.useFakeTimers();
    const fetchMock=vi.fn().mockResolvedValueOnce(new Response('limit',{status:429,headers:{'Retry-After':'1'}})).mockResolvedValueOnce(new Response(JSON.stringify(base)));
    vi.stubGlobal('fetch',fetchMock);
    const pending=fetchRecordSet([base.id!],new AbortController().signal);
    await vi.advanceTimersByTimeAsync(999);
    expect(fetchMock).toHaveBeenCalledTimes(1);
    await vi.advanceTimersByTimeAsync(1);
    expect((await pending)[0]!.run.id).toBe(base.id);
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });
  it('prints all original A/B records and treats different network as descriptive, not repetition',()=>{
    const b={...withID('b',14),settings:{...base.settings,network:{...base.settings.network!,db_rtt_ms:0}}};
    const html=recordSetReport('comparison',[record(base),record(b)],'en');
    expect(html).toContain('Recorded A/B comparison');
    expect(html).toContain('Same verified request plan; WAN');
    expect(html).toContain('Δ A/B');
    expect(html).toContain('HTTP p95');
    expect(html).toContain('data-record-id="'+base.id+'"');
    expect(html).toContain('data-record-id="'+b.id+'"');
    expect(html).not.toContain('<script');
    expect(html).toContain("default-src 'none'");
    expect(()=>recordSetReport('repeatability',[record(base),record(b)],'en')).toThrow('conditions');
    const partial={...b,state:'cancelled' as const,error:'</pre><script>unsafe()</script>'};
    const absolute=recordSetReport('comparison',[record(base),record(partial)],'en');
    expect(absolute).toContain('Absolute only');
    expect(absolute).toContain('&lt;script&gt;');
    expect(absolute).not.toContain('<script>');
  });
  it('uses the median of independent run p95 values, not pooled percentiles',()=>{
    const entries=[record(base),record(withID('b',14)),record(withID('c',19))];
    const html=recordSetReport('repeatability',entries,'ru');
    expect(html).toContain('Отчёт о повторяемости');
    expect(html).toContain('14 мс');
    expect(html).toContain('12–19');
    expect(html).toContain('не объединённый p95');
    expect(JSON.parse(recordBundle('repeatability',entries)).records.map((r:Run)=>r.id)).toEqual(entries.map(r=>r.run.id));
    expect(()=>recordSetReport('repeatability',[entries[0]!,entries[0]!],'en')).toThrow('distinct');
  });
});
