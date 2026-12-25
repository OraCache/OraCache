import {describe,expect,it} from 'vitest';
import {renderToStaticMarkup} from 'react-dom/server';
import {PhaseEvidence,phaseEvidenceComparable} from './benchmark-phase-evidence';
import {I18nProvider} from './i18n';
import {completeEvidence} from './benchmark-repeatability';
import type {Run,Result} from './benchmark';

function make(mode:Result['mode'],latency:number,sql:number):Result{
  const read={sent:90,success:90,errors:0,late:0,capacity:0,p95_ms:latency};
  const write={sent:10,success:10,errors:0,late:0,capacity:0,p95_ms:1};
  return {mode,requests:100,success:100,errors:0,duration_ms:1000,rps:100,p50_ms:1,p95_ms:latency,p99_ms:20,
    db_selects:sql,pg_selects:sql,hits:90-sql,misses:sql,hit_rate:(90-sql)/90,
    pulse:{read,write,ops:{select:sql,update:10,get:90,fill:sql,invalidate:10},missing:0,limit:256,peak_in_flight:5,verified_writes:10,pg_updates:10}};
}
function run():Run{return {topology_status:'matched',state:'done',phase:'done',completed:300,total:300,settings:{scenario:'read',view:'basic',rate_mode:'fixed',requests:100,rps:90,concurrency:8,seed:42,pulse:{auto_concurrency:true,write_rps:10}},results:[make('direct',2,90),make('cold',4,60),make('warm',3,0)]}}
const render=(r:Run)=>renderToStaticMarkup(<I18nProvider initialLang="en"><PhaseEvidence run={r} showRead showWrite/></I18nProvider>);

describe('phase evidence',()=>{
  it('distinguishes slower reads from lower database load on equal traces',()=>{
    const r=run();expect(phaseEvidenceComparable(r)).toBe(true);expect(completeEvidence(r)).toBe(true);
    const html=render(r);expect(html).toContain('50% longer');expect(html).toContain('100% fewer');expect(html).not.toContain('faster');
  });
  it('retains per-phase measurements but withholds percentage comparisons on skips or topology drift',()=>{
    const r=run();r.results![2]!.pulse!.read.capacity=1;
    expect(phaseEvidenceComparable(r)).toBe(false);expect(render(r)).not.toContain('class="phase-change"');expect(render(r)).toContain('Database reads');expect(render(r)).toContain('generator skipped');
    expect(phaseEvidenceComparable({...run(),topology_status:'changed'})).toBe(false);
    expect(phaseEvidenceComparable({...run(),topology_status:'start_only'})).toBe(false);
  });
  it('does not compare unequal read/write mixes or incomplete measurements',()=>{
    const r=run(), p=r.results![2]!.pulse!;p.read.success=89;p.write.success=11;
    expect(phaseEvidenceComparable(r)).toBe(false);expect(phaseEvidenceComparable({...run(),state:'running'})).toBe(false);
    expect(phaseEvidenceComparable({...run(),results:[make('warm',2,0)]})).toBe(false);
  });
  it('keeps raw data but does not endorse unverified network delays or contradictory write counters',()=>{
    const r=run();r.settings.network={client_rtt_ms:0,cache_rtt_ms:0,db_rtt_ms:60};
    expect(render(r)).toContain('network conditions were not verified');expect(completeEvidence(r)).toBe(false);
    const legacy={...r,topology_status:undefined};expect(phaseEvidenceComparable(legacy)).toBe(false);expect(completeEvidence(legacy)).toBe(false);
    delete r.settings.network;r.results![2]!.pulse!.pg_updates=12;
    expect(render(r)).toContain('counters disagree');expect(phaseEvidenceComparable(r)).toBe(false);
  });
  it('does not silently substitute overall p95 when no successful reads were observed',()=>{
    const r=run();const p=r.results![2]!.pulse!;p.read.success=0;
    const html=render(r);expect(html).toContain('—');expect(html).not.toContain('class="phase-change"');
  });
  it('keeps one semantic table with operation-specific compact labels and linked headers',()=>{
    const r=run();
    const ru=(showRead:boolean,showWrite:boolean)=>renderToStaticMarkup(<I18nProvider initialLang="ru"><PhaseEvidence run={r} showRead={showRead} showWrite={showWrite}/></I18nProvider>);
    for(const html of [ru(true,false),ru(true,true)]){
      expect(html).toContain('role="table"');expect(html).toContain('Задержка чтения · p95');
      expect(html.match(/class="phase-narrow-label" aria-hidden="true">p95/g)).toHaveLength(3);
      expect(html.match(/class="phase-narrow-label" aria-hidden="true">Чтений в БД/g)).toHaveLength(3);
      expect(html.match(/role="cell" headers="[^" ]+ [^" ]+"/g)).toHaveLength(6);
      expect(html.match(/role="rowheader"/g)).toHaveLength(3);
      expect(html).toContain('Прогретый кэш');expect(html).not.toContain('Записей в БД');
    }
    const write=ru(false,true);expect(write).toContain('Задержка записи · p95');
    expect(write.match(/class="phase-narrow-label" aria-hidden="true">Записей в БД/g)).toHaveLength(3);
    expect(write).not.toContain('Чтений в БД');
  });

});
