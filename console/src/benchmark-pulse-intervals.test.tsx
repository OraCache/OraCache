import {describe,expect,it} from 'vitest';
import {renderToStaticMarkup} from 'react-dom/server';
import {PulseDashboard} from './benchmark-pulse';
import type {Run,PhaseWindow} from './benchmark';
import {I18nProvider} from './i18n';

const window=(start_ms:number,end_ms:number,p95_ms:number|undefined,success=1):PhaseWindow=>({start_ms,end_ms,p95_ms,success,completed:success,errors:0,rps:1,hits:0,misses:0,response_selects:0});
const render=(windows:PhaseWindow[])=>renderToStaticMarkup(<I18nProvider initialLang="en"><PulseDashboard run={{state:'running',phase:'direct',completed:1,total:100,settings:{scenario:'read',view:'basic',rate_mode:'fixed',requests:100,rps:100,concurrency:8,seed:42},results:[],series:[{mode:'direct',interval_ms:1000,partial:true,windows}]} as Run}/></I18nProvider>);
const readChart=(html:string)=>html.match(/<section class="pulse-chart"><h4>Read latency[\s\S]*?<\/section>/)?.[0]??'';
const segments=(html:string)=>[...html.matchAll(/data-window-start-ms="([^"]*)" data-window-end-ms="([^"]*)" data-window-value="([^"]*)" data-short-window="([^"]*)">[\s\S]*?<path d="M([^ ]+) ([^ ]+) H([^"]+)"/g)].map(m=>({start:Number(m[1]),end:Number(m[2]),value:Number(m[3]),short:m[4],x1:Number(m[5]),y:Number(m[6]),x2:Number(m[7])}));
describe('measured Pulse intervals',()=>{
  it('draws disconnected exact horizontal ranges for a complete and short final interval, omitting a missing window',()=>{
    const chart=readChart(render([window(0,1000,5),window(1000,2000,undefined,0),window(2000,2350.125,7)]));
    const ranges=segments(chart);
    expect(ranges).toHaveLength(2);
    expect(ranges.map(({start,end,value,short})=>({start,end,value,short}))).toEqual([{start:0,end:1000,value:5,short:'false'},{start:2000,end:2350.125,value:7,short:'true'}]);
    expect(ranges[0]?.x1).toBe(2);expect(ranges[0]!.x2).toBeCloseTo(2+1000/2350.125*316,8);
    expect(ranges[1]!.x1).toBeCloseTo(2+2000/2350.125*316,8);expect(ranges[1]!.x2).toBe(318);
    expect(chart).toContain('0–1 s');expect(chart).toContain('2–2.350125 s');expect(chart).toContain('short interval');
  });
  it('does not reintroduce a diagonal or a speculative step between neighboring observed aggregates',()=>{
    const chart=readChart(render([window(0,1000,3),window(1000,2000,9),window(3000,3500,0)]));
    const ranges=segments(chart);expect(ranges).toHaveLength(3);
    expect(ranges[0]!.x2).toBe(ranges[1]!.x1);expect(ranges[0]!.y).not.toBe(ranges[1]!.y);
    expect(ranges[1]!.x2).toBeLessThan(ranges[2]!.x1);expect(ranges[2]!.value).toBe(0);
    expect(chart.match(/<path d="M[^"]*L/g)).toBeNull();
  });
  it('never draws zero-duration or unsuccessful latency samples even if the source contains stale p95',()=>{
    const chart=readChart(render([window(0,1000,4,0),window(1000,1000,99),window(1000,1500,6)]));
    expect(segments(chart).map(p=>p.value)).toEqual([6]);
    expect(chart).not.toContain('data-window-value="4"');expect(chart).not.toContain('data-window-value="99"');
    expect(chart).toContain('aria-description=');
  });
});
