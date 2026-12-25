import {openAdvanced,openNetwork,openTechnicalReport} from './benchmark-controls';
import {networkEvidence} from '../src/benchmark-network-evidence';
import {downloadRawRecord} from './download-record';
import { expect,test } from '@playwright/test';
import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { execFileSync } from 'node:child_process';
import type { Run } from '../src/benchmark';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK!=='1','Run on dedicated default profile benchmark');
test.use({viewport:{width:1440,height:950},video:{mode:'on',size:{width:1440,height:950}},reducedMotion:'no-preference'});
test('stops only the active run, resets RTT, and compares exact terminal history',async({page})=>{
  const capture=process.env.CONSOLE_SCREENSHOTS;
  if(capture)await mkdir(capture,{recursive:true});
  const reactErrors:string[]=[];
  page.on('console',message=>{if(message.type()==='error'&&message.text().includes('same key'))reactErrors.push(message.text());});
  await page.goto('/settings');
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  await page.goto('/benchmark?scenario=read');
  const current=async()=>await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;
  const start=page.getByRole('button',{name:'Запустить сравнение'});
  await expect(start).toBeEnabled();
  await openAdvanced(page);
  const requestCount=page.getByLabel('Запросов на каждый этап');
  const rate=page.getByLabel('Режим нагрузки');
  const rps=page.getByLabel('Чтение, запр./с');
  await openNetwork(page);
  const preset=page.getByLabel('Сетевой сценарий');
  await requestCount.fill('100');
  await rate.selectOption('fixed');
  await rps.fill('20');
  await preset.selectOption('remote_db');
  await start.click();
  await expect.poll(async()=>{const r=await current();return r.live?.completed??0;},{timeout:20000}).toBeGreaterThan(0);
  const started=await current();
  expect(started.id).toBeTruthy();
  const stop=page.getByRole('button',{name:'Остановить прогон'});
  await expect(stop).toBeEnabled();
  if(capture)await page.screenshot({path:join(capture,'history-active-stop.png')});
  const stoppedResponse=page.waitForResponse(r=>r.request().method()==='POST'&&r.url().endsWith(`/runs/${started.id}/cancel`));
  await stop.click();
  expect((await stoppedResponse).status()).toBe(202);
  await expect.poll(async()=>(await current()).state,{timeout:20000}).toBe('cancelled');
  const cancelled=await current();
  expect(cancelled.id).toBe(started.id);
  expect(cancelled.cancel_requested).toBe(true);
  expect(cancelled.network_checks?.at(-1)).toMatchObject({stage:'cleared',status:'matched',verified_proxies:3});
  await openTechnicalReport(page);
  await expect(page.locator('.instrument-comparison [data-direction="lower"],.instrument-comparison [data-direction="higher"]')).toHaveCount(0);
  expect(cancelled.series?.some(s=>s.partial)).toBe(true);
  await expect(page.locator('.cockpit-observation-label')).toHaveText('Прогон остановлен');
  await expect(page.locator('.cockpit-stages [data-stage="finish"]')).toHaveAttribute('data-state','stopped');
  await expect(start).toBeEnabled();
  // Verify actual toxics before launching another run, not merely the next
  // run's nominal settings. This test is intentionally scoped to the Mac demo.
  if(process.env.CONSOLE_TEST_DOCKER_CONTEXT==='colima'){
    for(const name of ['client','cache','db']){
      const output=execFileSync('docker',['--context','colima','compose','-p','oracache-profiles','-f','../compose.cp.yaml','-f','../compose.profiles.yaml','exec','-T','oracache-load','wget','-qO-',`http://oracache-network:8474/proxies/${name}/toxics`],{encoding:'utf8'});
      expect(JSON.parse(output)).toEqual([]);
    }
  }
  await page.getByRole('button',{name:'Сбросить задержки'}).click();
  await rate.selectOption('unlimited');
  const completed:Run[]=[];
  for(const plan of ['local','remote_db']){
    await preset.selectOption(plan);
    await start.click();
    await expect.poll(async()=>{const r=await current();return r.state==='done'&&r.settings.network?.db_rtt_ms===(plan==='local'?0:60);},{timeout:25000}).toBe(true);
    const run=await current();
    expect(run.results?.every(r=>r.requests===100&&r.success===100&&r.errors===0)).toBe(true);
    expect(run.settings.rate_mode).toBe('unlimited');
    expect(networkEvidence(run)).toBe('verified');
    expect(run.topology_status).toBe('matched');
    completed.push(run);
    await expect(start).toBeEnabled();
  }
  const history=await(await page.request.get('/api/v1/benchmark/runs/history')).json() as Run[];
  expect(history.slice(0,3).map(r=>r.id)).toEqual([completed[1]?.id,completed[0]?.id,cancelled.id]);
  expect(history.every(r=>!r.series)).toBe(true);
  const archived=await(await page.request.get(`/api/v1/benchmark/runs/${cancelled.id}`)).json() as Run;
  expect(archived).toEqual(cancelled);
  const stale=await page.request.post(`/api/v1/benchmark/runs/${cancelled.id}/cancel`,{data:{},headers:{Origin:new URL(page.url()).origin}});
  expect(stale.status()).toBe(409);
  expect((await current()).id).toBe(completed[1]?.id);
  const trigger=page.getByRole('button',{name:/Журнал прогонов/});
  await trigger.click();
  const dialog=page.getByRole('dialog',{name:'Журнал прогонов'});
  await expect(dialog).toBeVisible();
  await expect(dialog.locator('.history-item')).toHaveCount(history.length);
  const compare=dialog.getByLabel('Сравнить A с другим прогоном (B)');
  await compare.selectOption(completed[0]!.id!);
  await expect(dialog.getByRole('heading',{name:'Сравнение сохранённых прогонов'})).toBeVisible();
  await expect(dialog.locator('.archive-comparison-note')).toContainText('План нагрузки совпадает');
  await expect(dialog.locator('.archive-chart .phase-timeline')).toBeVisible();
  if(capture){
    await page.screenshot({path:join(capture,'history-compare.png')});
    await dialog.locator('.archive-comparison').scrollIntoViewIfNeeded();
    await page.screenshot({path:join(capture,'history-comparison-table.png')});
    await writeFile(join(capture,'history-runs.json'),JSON.stringify([cancelled,...completed],null,2));
  }
  await dialog.locator('.history-item').filter({hasText:'#'+cancelled.id!.slice(0,8)}).click();
  await expect(dialog.locator('.archive-facts[data-slot="A"]')).toHaveCount(1);
  await expect(dialog.locator('.archive-facts[data-slot="A"]')).toHaveAttribute('data-run-id',cancelled.id!);
  await expect(dialog.locator('.archive-facts[data-slot="A"] .badge').first()).toHaveText('Отменено');
  expect(reactErrors).toEqual([]);
  await expect(dialog.getByText('Результаты измерений',{exact:true})).toBeVisible();
  await dialog.getByText('Результаты измерений',{exact:true}).click();
  const raw=await downloadRawRecord(page,dialog);
  expect(JSON.parse(raw)).toEqual(cancelled);
  await page.keyboard.press('Escape');
  await expect(dialog).not.toBeVisible();
  await expect(trigger).toBeFocused();
  await page.getByRole('button',{name:'Сменить тему'}).click();
  await page.setViewportSize({width:390,height:844});
  await trigger.click();
  await expect(dialog).toBeVisible();
  expect(await dialog.evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(await dialog.evaluate(el=>el.clientWidth));
  if(capture)await page.screenshot({path:join(capture,'history-mobile-light.png')});
  await dialog.getByRole('button',{name:'Закрыть журнал'}).click();
  await page.getByRole('button',{name:'Переключить на английский'}).click();
  await page.getByRole('button',{name:/Run journal/}).click();
  await expect(page.getByRole('dialog',{name:'Run journal'})).toBeVisible();
  await page.keyboard.press('Escape');
});
