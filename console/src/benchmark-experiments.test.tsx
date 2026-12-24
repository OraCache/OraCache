import {describe,expect,it} from 'vitest';
import {renderToStaticMarkup} from 'react-dom/server';
import {experimentSettings,selectedExperiment,QuickExperiments} from './benchmark-experiments';
import {comparisonNetworkChanges,comparisonSeries} from './benchmark-comparison';
import {ComparisonChart,ComparisonConditions} from './benchmark-comparison-chart';
import {english,I18nProvider} from './i18n';
import type {Run,Result} from './benchmark';
import {networkPresets,selectedPreset} from './benchmark';

describe('guided experiment drafts',()=>{
  it('changes only the database link between the two overview drafts',()=>{
    const local=experimentSettings('local_overview',['b','c']);
    const wan=experimentSettings('database_wan',['b','c']);
    expect(wan).toEqual({...local,network:{...local.network,db_rtt_ms:60}});
    expect(local.network?.replication_rtt_ms).toEqual({b:0,c:0});
    expect(selectedExperiment(local)).toBe('local_overview');
    expect(selectedExperiment(wan)).toBe('database_wan');
    expect(selectedExperiment({...wan,requests:301})).toBeUndefined();
    expect(selectedExperiment({...wan,network:{...wan.network!,replication_rtt_ms:{b:40}}})).toBeUndefined();
    expect(selectedExperiment(experimentSettings('indexed_local',[]))).toBe('indexed_local');
    expect(selectedPreset(networkPresets.db_only)).toBe('db_only');
    expect(selectedPreset(networkPresets.remote_db)).toBe('remote_db');
    const html=renderToStaticMarkup(<I18nProvider initialLang="ru"><QuickExperiments settings={wan} disabled={false} prepare={()=>{}}/></I18nProvider>);
    expect(html).toContain('Только настройки');
    expect(html).toContain('Только БД +60 мс');
    expect(html).toContain('aria-pressed="true"');
    expect(html).toContain('Запуск вручную');
    expect(html).not.toContain('type="submit"');
  });
});
const result:Result={mode:'direct',requests:300,success:300,errors:0,duration_ms:3000,rps:100,p50_ms:5,p95_ms:10,p99_ms:20,db_selects:300,pg_selects:300,hits:0,misses:0,hit_rate:0};
const record=(id:string,scenario:'database_wan'|'local_overview'):Run=>{
  return {id:id.repeat(32),state:'done',phase:'done',completed:1000,total:1000,settings:experimentSettings(scenario,[]),
    results:[{...result,p95_ms:scenario==='database_wan'?75:2},{...result,mode:'cold',p95_ms:scenario==='database_wan'?85:5},{...result,mode:'warm',p95_ms:3,pg_selects:0,db_selects:0,hits:300,hit_rate:1}]};
};
describe('A/B measurement chart',()=>{
  it('retains the measured zero and absence separately and identifies the recorded change',()=>{
    const a=record('a','database_wan'),b=record('b','local_overview');
    expect(comparisonNetworkChanges(a,b,english)).toEqual([{label:'Profiles ↔ PostgreSQL',a:60,b:0}]);
    expect(comparisonNetworkChanges({...a,settings:{...a.settings,network:{...a.settings.network!,replication_rtt_ms:{c:40}}}},b,english)).toContainEqual({label:'Replication → c',a:40,b:undefined});
    expect(comparisonSeries(a,b,'latency',english).rows).toEqual([
      {label:'Direct',a:75,b:2},{label:'Cold cache',a:85,b:5},{label:'Warm cache',a:3,b:3}]);
    expect(comparisonSeries(a,b,'sql',english).rows[2]).toEqual({label:'Warm cache',a:0,b:0});
    const incomplete={...b,results:b.results!.slice(0,1)};
    expect(comparisonSeries(a,incomplete,'sql',english).rows[2]).toEqual({label:'Warm cache',a:0,b:undefined});
    const html=renderToStaticMarkup(<><ComparisonConditions a={a} b={b}/><ComparisonChart a={a} b={b}/></>);
    expect(html).toContain('Shared scale');
    expect(html).toContain('A 60 · B 0');
    expect(html).toContain('Topology differs or is unverified');
    expect(html).toContain('data-value="75"');
  });
});
