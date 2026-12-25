import {describe,expect,it} from 'vitest';
import {renderToStaticMarkup} from 'react-dom/server';
import {MemoryRouter} from 'react-router';
import {OverviewEvidence,latestArchivedExperiment} from './overview-benchmark-evidence';
import {I18nProvider} from './i18n';
import type {Run,Result} from './benchmark';
const direct:Result={mode:'direct',requests:100,success:100,errors:0,duration_ms:1000,rps:100,p50_ms:70,p95_ms:75,p99_ms:80,pg_selects:100,db_selects:100,hits:0,misses:0,hit_rate:0};
const warm:Result={...direct,mode:'warm',p50_ms:8,p95_ms:10,p99_ms:15,pg_selects:0,db_selects:0,hits:100,hit_rate:1};
const base:Run={id:'a'.repeat(32),state:'done',phase:'done',completed:350,total:350,settings:{scenario:'read',view:'overview',requests:100,concurrency:8,rps:100,seed:42,network:{client_rtt_ms:0,cache_rtt_ms:0,db_rtt_ms:60}},results:[direct,{...direct,mode:'cold'},warm]};
const render=(entries:readonly Run[],error?:string)=>renderToStaticMarkup(<MemoryRouter><I18nProvider initialLang="ru"><OverviewEvidence entries={entries} error={error}/></I18nProvider></MemoryRouter>);
describe('overview recorded evidence',()=>{
  it('uses the last terminal record rather than a favorable older result',()=>{
    const failed:Run={...base,id:'b'.repeat(32),state:'error',results:[direct],completed:150};
    expect(latestArchivedExperiment([failed,base],'read')?.id).toBe(failed.id);
    const html=render([failed,base]);
    expect(html).toContain('Последний HTTP-замер');
    expect(html).toContain('Неполный/неподтверждённый');
    expect(html).toContain('archive='+failed.id);
    expect(html).not.toContain('archive='+base.id);
  });
  it('shows exact recorded HTTP counts and separates unavailable/live data',()=>{
    const html=render([base]);
    expect(html).toContain('RTT 0/0/60 мс');
    expect(html).toContain('HTTP p95 · БД / прогретый кэш');
    expect(html).toContain('SQL SELECT · БД / прогретый кэш');
    expect(html).toContain('не текущие RPC-метрики');
    expect(html).toContain('archive='+base.id);
    expect(render([])).toContain('Пока нет сохранённых экспериментов');
    expect(render([base],'unavailable')).toContain('Последний доступный снимок журнала');
  });
});
