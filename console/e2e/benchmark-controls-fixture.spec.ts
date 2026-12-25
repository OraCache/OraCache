import {expect,test} from '@playwright/test';
import type {Run} from '../src/benchmark';
import type {BenchmarkTopology} from '../src/benchmark-topology';
import {demoPresetSettings} from '../src/benchmark-demo-presets';
import {openAdvanced,selectBenchmarkMode} from './benchmark-controls';

// Browser-only fixture: every API call is intercepted. No Compose deployment,
// data changes, or actual benchmark requests. Real measurement specs are separate.
test('one compact mode selector, honest presets, locking and topology access',async({page})=>{
  const errors:string[]=[];
  page.on('pageerror',error=>errors.push(error.message));
  await page.addInitScript(()=>localStorage.setItem('oracache-language','ru'));
  const topology:BenchmarkTopology={ready:true,revision:1,partition_count:1,regions:[{id:'region-a',role:'master',gateways:[{id:'gw-a',ready:true}],partitions:[{id:0,group_id:'group-a',leader:'node-a',replicas:[{id:'node-a',ready:true,role:'leader'}]}]}],replication_targets:[]};
  let current:Run={state:'idle',phase:'idle',completed:0,total:0,settings:demoPresetSettings('local_overview',[]),results:[]};
  const posts:string[]=[];
  await page.route('**/api/v1/**',async route=>{
    const path=new URL(route.request().url()).pathname;
    switch(path){
      case '/api/v1/config':return route.fulfill({json:{benchmark_enabled:true,profile:'Local Docker',regions:[],grafana:'',version:'fixture',write_enabled:false,docker_writes:false,image:'',network:''}});
      case '/api/v1/snapshot':return route.fulfill({json:{at:new Date().toISOString(),topology_at:new Date().toISOString(),control:'connecting',docker:'',monitoring:'',grafana:'',config:null,routes:null,metrics:null,containers:null,events:[]}});
      case '/api/v1/benchmark/runs/current':return route.fulfill({json:current});
      case '/api/v1/benchmark/runs/history':return route.fulfill({json:[]});
      case '/api/v1/benchmark/topology':return route.fulfill({json:topology});
      case '/api/v1/benchmark/runs':{
        posts.push(path);
        current={...current,id:'ui-fixture-only',state:'running',phase:'direct',settings:route.request().postDataJSON() as Run['settings'],total:100};
        return route.fulfill({status:202,json:current});
      }
      case '/api/v1/demo-stand/status':return route.fulfill({status:404,json:{error:'No stand in the UI fixture'}});
      default:return route.fulfill({status:404,json:{error:'Fixture does not implement this route'}});
    }
  });
  await page.goto('/benchmark');
  const mode=page.getByRole('combobox',{name:'Что тестируем',exact:true});
  const preset=page.getByRole('combobox',{name:'Сценарий',exact:true});
  const read=page.getByRole('spinbutton',{name:'Чтение, запр./с'});
  const write=page.getByRole('spinbutton',{name:'Запись, запр./с'});
  const start=page.getByRole('button',{name:'Запустить сравнение',exact:true});
  await expect(start).toBeEnabled();
  await expect(mode).toHaveValue('read');
  await expect(mode.locator('option[value="replication"]')).toBeDisabled();
  await expect(page.locator('.pulse-map')).toBeVisible();
  await expect(page.locator('.benchmark-network')).not.toBeVisible();
  await expect(page.locator('.pulse-more')).not.toHaveAttribute('open','');
  await expect(page.locator('.cockpit-details-drawer')).not.toHaveAttribute('open','');
  await preset.selectOption('database_wan');
  await expect(preset).toHaveValue('database_wan');
  await expect(page.getByRole('spinbutton',{name:'Задержка БД'})).toHaveValue('60');
  await read.fill('101');
  await expect(preset).toHaveValue('');
  await preset.selectOption('mixed');
  await expect(read).toHaveValue('200');
  await expect(write).toHaveValue('20');
  await expect(page.getByRole('spinbutton',{name:'Задержка БД'})).toHaveValue('0');
  expect(posts).toHaveLength(0);
  await openAdvanced(page);
  await expect(page.getByLabel('Запросов на каждый этап')).toHaveValue('1000');
  await expect(page.locator('select[name="auto_concurrency"]')).toHaveValue('auto');
  await expect(page.locator('input[name="concurrency"]')).toHaveCount(0);
  await page.getByLabel('Выбор профилей').selectOption('uniform');
  await expect(preset).toHaveValue('');
  await page.getByRole('button',{name:'Подробности сети'}).click();
  await expect(page.locator('.benchmark-network')).toBeVisible();
  await expect(page.locator('.benchmark-network').locator('..').locator(':scope > summary')).toBeFocused();
  await selectBenchmarkMode(page,'stress');
  await expect(page.getByRole('button',{name:'Запустить стресс-тест'})).toBeVisible();
  await page.getByRole('button',{name:'К настройкам стенда'}).click();
  await expect(mode).toHaveValue('read');
  await preset.selectOption('local_overview');
  await start.click();
  await expect(mode).toBeDisabled();
  await expect(preset).toBeDisabled();
  await expect(read).toBeDisabled();
  await expect(page.getByRole('button',{name:'Остановить прогон'})).toBeEnabled();
  expect(posts).toHaveLength(1);
  expect(current.settings.pulse).toEqual({auto_concurrency:true,write_rps:0});
  current={...current,state:'done',phase:'done'};
  await expect(start).toBeEnabled();
  await page.setViewportSize({width:390,height:844});
  expect(await page.locator('body').evaluate(body=>body.scrollWidth)).toBeLessThanOrEqual(390);
  expect(errors).toEqual([]);
});
