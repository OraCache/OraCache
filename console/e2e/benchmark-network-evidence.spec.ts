import {openAdvanced,openNetwork,openTechnicalReport,selectBenchmarkMode} from './benchmark-controls';
import {expect,test} from '@playwright/test';
import {mkdir,readFile,writeFile} from 'node:fs/promises';
import {join} from 'node:path';
import type {Run} from '../src/benchmark';
import {networkEvidence} from '../src/benchmark-network-evidence';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK!=='1'&&process.env.CONSOLE_TEST_REGIONAL_BENCHMARK!=='1','Dedicated real demos');
test.use({viewport:{width:1480,height:940}});
test('records observed WAN boundaries and refuses misleading relative KPIs for invalid evidence',async({page})=>{
  const regional=process.env.CONSOLE_TEST_REGIONAL_BENCHMARK==='1',port=regional?'4089':'4088';
  const capture=process.env.CONSOLE_SCREENSHOTS;
  if(capture)await mkdir(capture,{recursive:true});
  await page.goto('/settings');
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  await page.goto('/benchmark?scenario='+(regional?'replication':'read'));
  if(regional){
    await selectBenchmarkMode(page,'replication');
    await page.getByLabel('Последовательных записей').fill('4');
    await openNetwork(page);
    await page.locator('.cache-node-button').click();
    const dialog=page.getByRole('dialog',{name:'OraCache Топология'});
    await dialog.getByLabel('RTT репликации в region-b',{exact:true}).fill('40');
    await dialog.getByLabel('RTT репликации в region-c',{exact:true}).fill('160');
    await dialog.getByRole('button',{name:'Закрыть топологию'}).click();
  }else{
    await selectBenchmarkMode(page,'read');
    await page.getByRole('combobox',{name:'Сценарий',exact:true}).selectOption('database_wan');
    await openAdvanced(page);
    await page.getByLabel('Запросов на каждый этап').fill('120');
    await page.getByLabel('Чтение, запр./с').fill('60');
  }
  const pending=page.waitForResponse(r=>r.request().method()==='POST'&&r.url().endsWith('/api/v1/benchmark/runs'));
  await page.getByRole('button',{name:regional?'Проверить репликацию':'Запустить сравнение',exact:true}).click();
  const response=await pending;
  expect(response.status()).toBe(202);
  const started=await response.json() as Run;
  const current=async()=>await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;
  await expect.poll(async()=>{const r=await current();return r.id===started.id&&r.state!=='running';},{timeout:35000}).toBe(true);
  const run=await current();
  expect(run.state,run.error).toBe('done');
  expect(run.topology_status).toBe('matched');
  expect(networkEvidence(run)).toBe('verified');
  expect(run.network_checks).toHaveLength(regional?3:6);
  expect(run.network_checks?.every(c=>c.status==='matched'&&c.verified_proxies===(regional?7:3))).toBe(true);
  if(regional)expect(run.replication_results?.every(r=>r.delivered===4)).toBe(true);
  else expect(run.results?.every(r=>r.success===120&&r.errors===0)).toBe(true);
  await openTechnicalReport(page);
  const summary=page.locator(regional?'.replication-topology-snapshot':'.instrument-config');
  await expect(summary).toContainText('WAN на границах проверена');
  await page.getByText('Методика прогона',{exact:true}).click();
  const panel=page.locator('.bench-method .network-observation');
  await panel.locator('summary').click();
  await expect(panel.getByRole('rowheader',{name:'После сброса RTT'})).toBeVisible();
  await panel.scrollIntoViewIfNeeded();
  if(capture){await page.screenshot({path:join(capture,'wan-evidence-'+port+'.png')});await writeFile(join(capture,'wan-evidence-'+port+'.json'),JSON.stringify(run,null,2));}
  const download=page.waitForEvent('download');
  await page.getByRole('button',{name:'Скачать HTML-отчёт'}).click();
  const htmlText=await readFile((await(await download).path())!,'utf8');
  expect(htmlText).toContain('Записанные проверки WAN на границах');
  expect(htmlText).toContain('После сброса RTT');
  expect(htmlText).toContain('network_checks');
  if(!regional){
    // Browser-only fault projection. Do not remove any actual Toxiproxy
    // configuration or alter the saved result.
    const fault:Run={...run,state:'error',error:'Synthetic browser-only network failure',network_checks:run.network_checks!.map(c=>c.stage==='before_cleanup'?{...c,status:'failed',verified_proxies:undefined,error:'synthetic observation mismatch'}:c)};
    await page.route('**/api/v1/benchmark/runs/current',route=>route.fulfill({status:200,json:fault}));
    await page.goto('/benchmark?scenario=read');
    await openTechnicalReport(page);
    const instrument=page.locator('.instrument-comparison');
    await expect(instrument).toContainText('Сравнение не подтверждено; только абсолютные значения.');
    await expect(instrument.locator('[data-direction="lower"],[data-direction="higher"]')).toHaveCount(0);
    await expect(page.locator('.phase-band[data-state="final"]')).toHaveCount(3);
    await expect(page.locator('.instrument-config')).toContainText('Проверка WAN не прошла');
    if(capture)await page.screenshot({path:join(capture,'invalid-wan-ui-fixture.png')});
  }
});
