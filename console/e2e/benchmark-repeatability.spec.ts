import {openAdvanced} from './benchmark-controls';
import {expect,test} from '@playwright/test';
import {mkdir,writeFile} from 'node:fs/promises';
import {join} from 'node:path';
import type { Run } from '../src/benchmark';
import {median,repetitionCohort} from '../src/benchmark-repeatability';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK!=='1'&&process.env.CONSOLE_TEST_REGIONAL_BENCHMARK!=='1','Dedicated real profile demo only');
test.use({viewport:{width:1480,height:1000},video:{mode:'on',size:{width:1480,height:1000}},reducedMotion:'reduce'});
test('prepares exact saved settings, measures repeats, and presents distinct recorded p95s',async({page})=>{
  const regional=process.env.CONSOLE_TEST_REGIONAL_BENCHMARK==='1';
  const port=regional?'4089':'4088';
  const capture=process.env.CONSOLE_SCREENSHOTS;
  if(capture)await mkdir(capture,{recursive:true});
  const old=await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;
  const history=await(await page.request.get('/api/v1/benchmark/runs/history')).json() as Run[];
  const scenario=regional?'replication':'read';
  const source=history.find(r=>r.state==='done'&&(r.settings.scenario??'read')===scenario);
  expect(source?.id).toBeTruthy();
  await page.goto('/settings');
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  await page.goto(`/benchmark?scenario=${scenario}`);
  const launch=page.getByRole('button',{name:regional?'Проверить репликацию':'Запустить сравнение'});
  await expect(launch).toBeEnabled();
  if(old.id!==source!.id){
    await expect(page.locator('.benchmark-retained')).toContainText('#'+source!.id!.slice(0,8));
    await expect(page.locator('.benchmark-retained')).toContainText('настройки относятся к следующему прогону');
    if(capture)await page.screenshot({path:join(capture,`retained-result-${port}.png`)});
  }
  await page.goto(`/benchmark?scenario=${scenario}&archive=${source!.id}`);
  const dialog=page.getByRole('dialog',{name:'Журнал прогонов'});
  await expect(dialog).toBeVisible();
  const reuse=dialog.getByRole('button',{name:'Повторить настройки'});
  await expect(reuse).toBeEnabled();
  await reuse.click();
  await expect(dialog).not.toBeVisible();
  await expect(page.locator('.benchmark-draft-banner')).toContainText('#'+source!.id!.slice(0,8));
  await expect(page.locator('.benchmark-draft-banner')).toContainText('Текущая топология совпадает');
  expect(new URL(page.url()).searchParams.get('archive')).toBeNull();
  expect(new URL(page.url()).searchParams.get('scenario')).toBe(scenario);
  const afterPrepare=await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;
  expect(afterPrepare.id).toBe(old.id);
  if(regional){
    await expect(page.getByLabel('Последовательных записей')).toHaveValue(String(source!.settings.requests));
  }else{
    await openAdvanced(page);
    await expect(page.getByLabel('Запросов на каждый этап')).toHaveValue(String(source!.settings.requests));
    if(source!.settings.pulse?.auto_concurrency&&source!.settings.rate_mode!=='unlimited') await expect(page.locator('select[name="auto_concurrency"]')).toHaveValue('auto');
    else await expect(page.getByLabel('Параллельные запросы')).toHaveValue(String(source!.settings.concurrency));
    await expect(page.getByLabel('Режим нагрузки')).toHaveValue(source!.settings.rate_mode??'fixed');
    await expect(page.getByLabel('Сценарий нагрузки')).toHaveValue(source!.settings.view);
    await expect(page.getByLabel('Выбор профилей')).toHaveValue(source!.settings.access_pattern??'hot');
  }
  if(capture)await page.screenshot({path:join(capture,`prepared-draft-${port}.png`)});
  if(process.env.CONSOLE_REPEATABILITY_CHECK_ONLY==='1'){
    expect(old.state).toBe('idle');
    if(!regional)await expect(page.locator('.cockpit-observation-label')).toContainText('Сравнение завершено');
    return;
  }
  const repeats=regional?1:2;
  for(let i=0;i<repeats;i++){
    const started=page.waitForResponse(r=>r.request().method()==='POST'&&r.url().endsWith('/api/v1/benchmark/runs'));
    await launch.click();
    expect((await started).status()).toBe(202);
    await expect(launch).toBeEnabled({timeout:60000});
    const result=await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;
    expect(result.state).toBe('done');
    expect(result.id).not.toBe(source!.id);
    expect(result.settings).toEqual(source!.settings);
    if(!regional)expect(result.workload_plan).toEqual(source!.workload_plan);
  }
  const current=await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;
  const newHistory=await(await page.request.get('/api/v1/benchmark/runs/history')).json() as Run[];
  const cohort=repetitionCohort(current,newHistory);
  expect(cohort.length).toBeGreaterThanOrEqual(repeats+1);
  await page.goto(`/benchmark?scenario=${scenario}&archive=${current.id}`);
  await expect(dialog).toBeVisible();
  const panel=dialog.locator('.repeatability-panel');
  await expect(panel).toContainText(`${cohort.length} прогонов с одинаковыми условиями`);
  await expect(panel.locator('.repeatability-observation')).toHaveCount(cohort.length*(regional?(current.replication_results!.length+1):3));
  if(!regional){
    const warm=cohort.map(r=>r.results!.find(x=>x.mode==='warm')!.p95_ms);
    const expected=median(warm)!.toLocaleString('ru-RU',{maximumFractionDigits:2});
    await expect(panel.locator('.repeatability-row.warm .repeatability-value b')).toHaveText(expected);
  }
  await panel.scrollIntoViewIfNeeded();
  if(capture){await page.screenshot({path:join(capture,`repeatability-${port}.png`)});await writeFile(join(capture,`repeatability-cohort-${port}.json`),JSON.stringify(cohort,null,2));}
  await panel.getByRole('button',{name:'#'+source!.id!.slice(0,8),exact:true}).click();
  await expect(dialog.locator('.history-item[aria-pressed=true]')).toContainText('#'+source!.id!.slice(0,8));
  await page.setViewportSize({width:320,height:780});
  await panel.scrollIntoViewIfNeeded();
  expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(320);
  if(capture)await page.screenshot({path:join(capture,`repeatability-mobile-${port}.png`)});
});
