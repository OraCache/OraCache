import {describe,expect,it} from 'vitest';
import {renderToStaticMarkup} from 'react-dom/server';
import type {Run,Result,PhaseWindow} from './benchmark';
import {FlowLatencyPanel,flowIntervalPath} from './benchmark-flow-summary';

const window=(start:number,end:number,success:number,p95?:number):PhaseWindow=>({start_ms:start,end_ms:end,completed:success,success,errors:0,rps:success,hits:0,misses:0,response_selects:0,p95_ms:p95});
const result=(mode:Result['mode'],p95:number,pg:number):Result=>({mode,requests:100,success:100,errors:0,duration_ms:1000,rps:100,p50_ms:p95/2,p95_ms:p95,p99_ms:p95*2,db_selects:pg,pg_selects:pg,hits:100-pg,misses:pg,hit_rate:(100-pg)/100});
const read:Run={id:'a'.repeat(32),state:'done',phase:'done',completed:350,total:350,settings:{scenario:'read',requests:100,concurrency:8,rps:100,view:'basic',seed:42},results:[result('direct',100.4,100),result('cold',60,50),result('warm',17,0)],series:[{mode:'direct',interval_ms:1000,partial:false,windows:[window(0,1000,100,100.4),window(1000,2000,0),window(2000,3000,100,95)]}]};

describe('flow latency summary',()=>{
  it('draws actual intervals with a discontinuity at absent or invalid windows',()=>{
    const path=flowIntervalPath([{start:0,end:1000,value:10},{start:1000,end:2000,value:undefined},{start:2000,end:3000,value:20},{start:3000,end:4000,value:30}],4000,40);
    expect(path).toBe('M 0.00 103.50 H 90.00 M 180.00 69.00 H 270.00 L 270.00 34.50 H 360.00');
  });
  it('does not fabricate idle/starting latency or carry old run evidence across scenarios',()=>{
    const idle=renderToStaticMarkup(<FlowLatencyPanel scenario="read" starting={false}/>);
    expect(idle).toContain('No latency samples yet');expect(idle).not.toContain('data-series="direct"');
    const pending=renderToStaticMarkup(<FlowLatencyPanel scenario="read" run={read} starting/>);
    expect(pending).toContain('Preparing measurement');expect(pending).not.toContain('100.4');
    const another=renderToStaticMarkup(<FlowLatencyPanel scenario="stress" run={read} starting={false}/>);
    expect(another).not.toContain('100.4');expect(another).not.toContain('data-series="direct"');
  });
  it('publishes measured p95 and PostgreSQL SELECT counts with a failed-run caution',()=>{
    const html=renderToStaticMarkup(<FlowLatencyPanel scenario="read" run={{...read,state:'error'}} starting={false}/>);
    expect(html).toContain('100.4');expect(html).toContain('17');expect(html).toContain('SELECT');expect(html).toContain('absolute observations only');expect(html).toContain('data-series="direct"');
  });
  it('shows only observed replication points and excludes failed slave delivery',()=>{
    const run:Run={...read,settings:{...read.settings,scenario:'replication'},results:null,write_ack:{attempted:2,success:2,errors:0,p50_ms:1,p95_ms:2,p99_ms:2},replication_results:[{region:'b',attempted:2,delivered:1,mismatches:0,timeouts:1,p50_ms:5,p95_ms:5,p99_ms:5}],write_observations:[{number:1,ack_ok:true,ack_ms:1,deliveries:[{region:'b',state:'delivered',observed_ms:5}]},{number:2,ack_ok:true,ack_ms:2,deliveries:[{region:'b',state:'timeout',observed_ms:999}]}]};
    const html=renderToStaticMarkup(<FlowLatencyPanel scenario="replication" run={run} starting={false}/>);
    expect(html).toContain('Latency by write');expect(html).toContain('b · #1: 5 ms');expect(html).not.toContain('999');expect(html.match(/<circle /g)?.length).toBe(3);
  });
});
