import {describe,expect,it} from 'vitest';
import {renderToStaticMarkup} from 'react-dom/server';
import {PulseDashboard,latestFullWindow, type PulseWindow} from './benchmark-pulse';
import type {Run,PhaseSeries,PhaseWindow,Result} from './benchmark';
import {I18nProvider} from './i18n';

const draft:Run={state:'idle',phase:'idle',completed:0,total:0,results:[],settings:{scenario:'read',view:'basic',rate_mode:'fixed',requests:300,rps:200,concurrency:8,seed:42,pulse:{write_rps:20,auto_concurrency:true}}};
const counters:PulseWindow={
  read:{sent:194,success:190,errors:4,late:2,capacity:4,p95_ms:4},
  write:{sent:19,success:19,errors:0,late:0,capacity:1,p95_ms:12},
  ops:{select:50,update:19,get:190,fill:50,invalidate:19},missing:0
};
const windowFor=(pulse?:PulseWindow):PhaseWindow=>({pulse,start_ms:0,end_ms:1000,completed:213,success:209,errors:4,rps:213,p95_ms:12,hits:140,misses:50,response_selects:50});
const rowFor=(mode:Result['mode'],pulse?:PulseWindow):Result=>({mode,requests:220,success:209,errors:4,rps:213,duration_ms:1000,p50_ms:1,p95_ms:12,p99_ms:20,db_selects:50,pg_selects:50,hits:140,misses:50,hit_rate:.74,pulse:pulse&&{...pulse,limit:256,peak_in_flight:15,verified_writes:19,pg_updates:19}});
const seriesFor=(mode:PhaseSeries['mode'],pulse?:PulseWindow):PhaseSeries=>({mode,interval_ms:1000,partial:false,windows:[windowFor(pulse)]});
const render=(run?:Run)=>renderToStaticMarkup(<I18nProvider initialLang="en"><PulseDashboard run={run} draft={draft}/></I18nProvider>);
const dialValues=(markup:string)=>[...markup.matchAll(/class="pulse-dial[^"]*"[^>]*>/g)].map(row=>row[0].match(/data-value="([^"]*)"/)?.[1]);

describe('Pulse Flow telemetry',()=>{
  it('distinguishes six unavailable observations from configured targets',()=>{
    const markup=render();
    expect(dialValues(markup)).toEqual(Array(6).fill(undefined));
    expect(markup).toContain('target 200');
    expect(markup).toContain('target 20');
    expect(markup).toContain('No samples');
    expect(markup).toContain('aria-pressed="true" class="phase-all"');
  });
  it('reports the actual measured generator, PostgreSQL and cache counts for each operation',()=>{
    const run:Run={...draft,state:'done',phase:'done',results:[rowFor('warm',counters)],series:[seriesFor('warm',counters)]};
    expect(dialValues(render(run))).toEqual(['194','19','50','19','190','69']);
  });
  it('retains the available legacy SQL counters without inventing write measurements',()=>{
    const run:Run={...draft,state:'done',phase:'done',results:[rowFor('warm')],series:[seriesFor('warm')]};
    expect(dialValues(render(run))).toEqual([undefined,undefined,'50',undefined,undefined,undefined]);
  });
  it('shows all historical and current phase charts by default',()=>{
    const run:Run={...draft,state:'running',phase:'warm',results:[rowFor('direct',counters),rowFor('cold',counters)],series:[seriesFor('direct',counters),seriesFor('cold',counters),{...seriesFor('warm',counters),partial:true}]};
    const markup=render(run);
    for(const mode of ['direct','cold','warm']){
      expect((markup.match(new RegExp('data-series="'+mode+'"','g'))??[]).length).toBe(4);
    }
    expect(markup).toContain('Last measured interval');
  });
  it('does not present partial, unattributed cache or database operation counters as complete',()=>{
    const incomplete={...counters,missing:1};
    const run:Run={...draft,state:'running',phase:'warm',series:[{...seriesFor('warm',incomplete),partial:true}]};
    expect(dialValues(render(run))).toEqual(['194','19',undefined,undefined,undefined,undefined]);
  });
  it('waits for a sealed full interval and ignores the trailing polling sliver',()=>{
    const full=windowFor(counters),partial={...full,start_ms:0,end_ms:40};const one={...seriesFor('warm',counters),partial:true,windows:[partial]};
    expect(latestFullWindow(one)).toBeUndefined();const run:Run={...draft,state:'running',phase:'warm',series:[one]};expect(dialValues(render(run))).toEqual(Array(6).fill(undefined));expect(render(run)).toContain('Awaiting a full interval');
    expect(latestFullWindow({...one,windows:[full,{...partial,start_ms:1000,end_ms:1040}]})).toEqual(full);
  });
  it('uses verified server totals only for completed phases, leaving missing response intervals unavailable',()=>{
    const response={...counters,missing:4,ops:{...counters.ops,get:180,select:48}};
    const row=rowFor('warm',response);const ledger={verified:true,started_read:194,started_write:19,completed_read:194,completed_write:19,failed_read:4,failed_write:0,response_write_errors:4,select_attempts:51,update_attempts:19,ops:{...counters.ops,get:194,select:49},read_timeouts:4,write_timeouts:0};
    const measured={...row,db_selects:51,pg_selects:50,pulse:{...row.pulse!,accounting:ledger}};
    const run:Run={...draft,state:'done',phase:'done',results:[measured],series:[seriesFor('warm',response)]};
    const markup=render(run);expect(dialValues(markup)).toEqual(['194','19','50','19','194','69']);expect(markup).toContain('Ledger verified');expect(markup).toContain('Timeouts');expect(markup).toContain('Responses without counters');
    const bad={...run,results:[{...measured,pulse:{...measured.pulse,accounting:{...ledger,verified:false}}}]};
    expect(dialValues(render(bad))).toEqual(['194','19','50','19',undefined,undefined]);
    const active:Run={...run,state:'running',phase:'warm',results:[],series:[{...seriesFor('warm',response),partial:true}]};expect(dialValues(render(active))).toEqual(['194','19',undefined,undefined,undefined,undefined]);
  });
  it('shows adaptive admitted range separately from observed in-flight peak, only for maximum auto',()=>{
    const row=rowFor('warm',counters);const window={start_ms:0,end_ms:500,limit:8,next_limit:12,in_flight:6,peak_in_flight:8,mean_in_flight:5,success:50,errors:0,mean_latency_ms:2,reason:'probe_up'};
    const run:Run={...draft,state:'done',phase:'done',settings:{...draft.settings,rps:0,pulse:{auto_concurrency:true,write_rps:0,duration_sec:1,saturate_read:true,saturate_write:false}},results:[{...row,pulse:{...row.pulse!,adaptive:{policy:'adaptive-capacity-v1',read:[window,{...window,start_ms:500,end_ms:1000,limit:12,next_limit:18,peak_in_flight:11}]}}}],series:[seriesFor('warm',counters)]};
    expect(render(run)).toContain('GET 8–12 (peak 11)');expect(render(run)).not.toContain('GET 8–18');expect(render({...run,settings:{...run.settings,pulse:{...run.settings.pulse!,auto_concurrency:false}}})).not.toContain('GET 8–12');
  });
  it('keeps settled warm preparation in details and explicitly warns for pending or unavailable',()=>{
    const run:Run={...draft,state:'done',phase:'done',results:[rowFor('warm',counters)]},prep={status:'settled' as const,wait_ms:500,samples:2,expected_queues:2,last_pending:0};
    const good=render({...run,warm_preparation:prep});expect(good).toContain('<summary>Warm preparation</summary>');expect(good).toContain('not proof of cache data residency');expect(good).not.toContain('role="status">Replication queues settled');
    for(const status of ['pending','unavailable'] as const)expect(render({...run,warm_preparation:{...prep,status}})).toContain('class="phase-basis note" role="status">Replication queue');
  });
  it('groups actual server-handler dependency errors in closed counter details, across recorded phases',()=>{
    const row=rowFor('cold',counters);const ledger={verified:false,started_read:194,started_write:19,completed_read:194,completed_write:19,failed_read:4,failed_write:0,response_write_errors:0,select_attempts:51,update_attempts:19,ops:counters.ops,dependency_error_version:'dependency-v1',dependency_errors:[{operation:'read' as const,stage:'cache_get',cause:'grpc_deadline_exceeded',count:4}]};
    const run:Run={...draft,state:'error',phase:'cold',results:[{...row,pulse:{...row.pulse!,accounting:ledger}}],series:[seriesFor('cold',counters)]};
    const html=render(run);expect(html).toContain('Failed server handlers');expect(html).toContain('Cache GET · gRPC deadline exceeded: <b>4</b>');expect(html).toContain('Server-handler failures and HTTP errors are separate observations.');expect(html).not.toContain('grpc_deadline_exceeded');
  });
});
