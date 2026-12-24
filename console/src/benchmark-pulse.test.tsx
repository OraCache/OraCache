import {describe,expect,it} from 'vitest';
import {renderToStaticMarkup} from 'react-dom/server';
import {PulseDashboard, type PulseWindow} from './benchmark-pulse';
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
});
