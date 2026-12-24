import { describe,expect,it } from 'vitest';
import { renderToStaticMarkup } from 'react-dom/server';
import type { Result } from './benchmark';
import { LatencyDistributionPanel } from './benchmark-distribution';
import { latencyBounds, thresholdPercent, validLatencyDistribution, type LatencyDistribution } from './benchmark-latency';

const buckets=latencyBounds.map(le_ms=>({le_ms,cumulative:le_ms<1?0:le_ms<16?2:le_ms<64?3:4}));
const distribution:LatencyDistribution={version:'http-latency-v1',sample_count:4,buckets,min_ms:1,max_ms:64,overflow:0};
const result:Result={mode:'direct',requests:4,success:4,errors:0,duration_ms:100,rps:40,p50_ms:1,p95_ms:64,p99_ms:64,db_selects:4,pg_selects:4,hits:0,misses:0,hit_rate:0,latency_distribution:distribution};
describe('exact latency distribution',()=>{
  it('uses inclusive recorded counts, never estimated percentiles',()=>{
    expect(validLatencyDistribution(result)).toBe(distribution);
    expect(thresholdPercent(distribution,7)).toBe(75);
    expect(thresholdPercent(distribution,6)).toBe(50);
    const html=renderToStaticMarkup(<LatencyDistributionPanel results={[result]}/>);
    expect(html).toContain('75%');
    expect(html).toContain('3 / 4 responses');
    expect(html).toContain('Not recorded');
    expect(html).toContain('Exact cumulative counts');
    expect(html).toContain('distribution-line direct');
    expect(html).not.toContain('distribution-line cold');
  });
  it('rejects invalid counts, versions, bounds and missing legacy data',()=>{
    for(const invalid of [{...distribution,version:'other'},{...distribution,sample_count:3},{...distribution,overflow:1},{...distribution,buckets:buckets.slice(1)},{...distribution,min_ms:64}]){
      expect(validLatencyDistribution({...result,latency_distribution:invalid})).toBeUndefined();
    }
    const decreased=buckets.map((b,i)=>i===8?{...b,cumulative:1}:b);
    expect(validLatencyDistribution({...result,latency_distribution:{...distribution,buckets:decreased}})).toBeUndefined();
    expect(validLatencyDistribution({...result,latency_distribution:undefined})).toBeUndefined();
  });
  it('zero successes are not a zero-latency observation and overflow stays explicit',()=>{
    const empty={...distribution,sample_count:0,buckets:buckets.map(b=>({...b,cumulative:0})),min_ms:undefined,max_ms:undefined};
    expect(validLatencyDistribution({...result,success:0,latency_distribution:empty})).toBe(empty);
    expect(thresholdPercent(empty,7)).toBeUndefined();
    const overflow={...distribution,buckets:buckets.map(b=>({...b,cumulative:Math.min(b.cumulative,3)})),max_ms:9000,overflow:1};
    expect(validLatencyDistribution({...result,latency_distribution:overflow})).toBe(overflow);
    expect(thresholdPercent(overflow,16)).toBe(75);
  });
});
