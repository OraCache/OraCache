import {describe,expect,it} from 'vitest';
import {renderToStaticMarkup} from 'react-dom/server';
import {MemoryRouter} from 'react-router';
import {I18nProvider} from './i18n';
import {BenchmarkPage,type Run} from './benchmark';
import {StressResults} from './benchmark-stress';
import {defaultStressSettings,stressPlanned,stressPreset,validStressSettings,type StressStats} from './benchmark-stress-types';

const regions=['region-a','region-b'];
const base=stressPreset('mixed','region-a');
describe('native stress scenario',()=>{
  it('accepts 10k GET + 500 PUT, supports standalone one-region write and bounds total offers',()=>{
    expect(stressPlanned(base)).toBe(105_000);
    expect(validStressSettings(base,regions)).toBe(true);
    expect(validStressSettings(stressPreset('write','region-a'),['region-a'])).toBe(true);
    expect(validStressSettings(stressPreset('read','region-a'),['region-a'])).toBe(true);
    expect(validStressSettings({...base,read_regions:[]},regions)).toBe(false);
    expect(validStressSettings({...base,read_regions:['unknown']},regions)).toBe(false);
    expect(validStressSettings({...base,read_rps:20_000,duration_sec:30},regions)).toBe(true);
    expect(validStressSettings({...base,write_rps:10_001},regions)).toBe(false);
    expect(validStressSettings({...base,write_rps:10_000},regions)).toBe(true);
    expect(validStressSettings({...base,read_rps:0,write_rps:0,saturate_read:true,saturate_write:true},regions)).toBe(true);
    expect(validStressSettings({...base,saturate_read:true},regions)).toBe(false);
    expect(validStressSettings({...base,read_rps:0,saturate_read:true,read_regions:[]},regions)).toBe(false);
    expect(validStressSettings({...base,read_concurrency:257},regions)).toBe(false);
  });
  it('renders independent native controls without profile workload or direct/warm phases',()=>{
    const html=renderToStaticMarkup(<I18nProvider initialLang="ru"><MemoryRouter initialEntries={['/benchmark?scenario=stress']}><BenchmarkPage config={{benchmark_enabled:true,profile:'demo',regions:[],grafana:'',version:'test',write_enabled:false,docker_writes:false,image:'',network:''}}/></MemoryRouter></I18nProvider>);
    expect(html).toContain('Стресс-тест GET / PUT');expect(html).toContain('Чтение (GET), запр./с');expect(html).toContain('Запись (PUT), запр./с');
    expect(html).toContain('Только OraCache · без PostgreSQL');expect(html).toMatch(/<details class="stress-advanced"[^>]*><summary/);
    expect(html).not.toMatch(/<details class="stress-advanced"[^>]* open=/);
    expect(html).toContain('105');expect(html).toContain('128 синтетических ключей');
    expect(html).not.toContain('Расширенный профиль');expect(html).not.toContain('Холодный кэш');
  });
  it('shows actual successful/failed/dropped native measurements and never claims HTTP SQL savings',()=>{
    const read:StressStats={target_rps:10000,scheduled:10000,started:5500,success:5400,errors:100,cancelled:0,dropped:4500,late_dropped:2500,capacity_dropped:2000,not_scheduled:0,completed_rps:5450,success_rps:5351,p50_ms:2,p95_ms:4,p99_ms:8,misses:1};
    const write:StressStats={...read,target_rps:500,scheduled:500,started:500,success:500,errors:0,dropped:0,late_dropped:0,capacity_dropped:0,completed_rps:497,success_rps:497,misses:0};
    const run:Run={id:'a'.repeat(32),state:'done',phase:'done',completed:10500,total:10500,settings:{scenario:'stress',requests:0,concurrency:0,rps:0,seed:0,view:'basic',stress:{...defaultStressSettings,duration_sec:1,read_regions:['region-a']}},results:[],stress:{protocol:'native-grpc-open-loop-v1',write_region:'region-a',read_regions:['region-a'],prepare_ms:300,elapsed_ms:1008,offered_ms:1000,read,write,windows:[{start_ms:0,end_ms:1000,read:{started:5500,success:5400,errors:100,cancelled:0,dropped:4500,p95_ms:4},write:{started:500,success:500,errors:0,cancelled:0,dropped:0,p95_ms:8}}]}};
    const html=renderToStaticMarkup(<I18nProvider initialLang="ru"><StressResults run={run}/></I18nProvider>);
    expect(html).toContain('5 351');expect(html).toContain('4 500');expect(html).toContain('Пропущено до старта');expect(html).toContain('Из-за задержки генератора');expect(html).toContain('Из-за занятых слотов');expect(html).toContain('Успешный RPS');expect(html).not.toContain('PostgreSQL SELECT');
  });
});
