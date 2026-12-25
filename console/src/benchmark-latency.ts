import type { Result } from './benchmark';

export const latencyBounds = [0.125,0.25,0.5,1,2,4,8,16,32,64,128,256,512,1024,2048,4096,8192] as const;
export const defaultLatencyThreshold = 7; // 16 ms; inspection point, not an SLA
export interface LatencyDistribution {
  readonly version:string;
  readonly sample_count:number;
  readonly buckets:readonly {readonly le_ms:number;readonly cumulative:number}[];
  readonly overflow:number;
  readonly min_ms?:number;
  readonly max_ms?:number;
}

// Never infer a distribution from p50/p95/p99 or treat absent legacy data as 0.
export function validLatencyDistribution(result:Result|undefined):LatencyDistribution|undefined {
  const d=result?.latency_distribution;
  if(!result||!d||d.version!=='http-latency-v1'||!Number.isSafeInteger(d.sample_count)||d.sample_count<0||d.sample_count!==result.success||
    !Number.isSafeInteger(d.overflow)||d.overflow<0||!Array.isArray(d.buckets)||d.buckets.length!==latencyBounds.length)return undefined;
  let previous=0;
  for(let i=0;i<latencyBounds.length;i++){
    const b=d.buckets[i];
    if(!b||b.le_ms!==latencyBounds[i]||!Number.isSafeInteger(b.cumulative)||b.cumulative<previous||b.cumulative>d.sample_count)return undefined;
    previous=b.cumulative;
  }
  if(previous+d.overflow!==d.sample_count)return undefined;
  if(!d.sample_count)return d.min_ms===undefined&&d.max_ms===undefined?d:undefined;
  const min=d.min_ms,max=d.max_ms;
  if(min===undefined||max===undefined||!Number.isFinite(min)||!Number.isFinite(max)||min<0||max<min)return undefined;
  if(d.buckets.some(b=>(b.le_ms<min&&b.cumulative!==0)||(b.le_ms>=min&&b.cumulative===0)||(b.le_ms>=max&&b.cumulative!==d.sample_count)||(b.le_ms<max&&b.cumulative===d.sample_count)))return undefined;
  return d;
}
export function thresholdPercent(d:LatencyDistribution|undefined,index:number):number|undefined {
  const count=d?.buckets[index]?.cumulative;
  return d&&d.sample_count>0&&count!==undefined?100*count/d.sample_count:undefined;
}
