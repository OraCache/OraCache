import {openAdvanced,openNetwork,openTechnicalReport} from './benchmark-controls';
import {expect,test} from '@playwright/test';
import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import type { Run } from '../src/benchmark';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK!=='1','Run on dedicated local profile demo');
test.use({viewport:{width:1440,height:950},video:{mode:'on',size:{width:1440,height:950}},reducedMotion:'reduce'});
test('records an identical ordered trace for repeat runs and different locality plans across real phases',async({page})=>{
  const capture=process.env.CONSOLE_SCREENSHOTS;
  if(capture)await mkdir(capture,{recursive:true});
  await page.goto('/settings');
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  await page.goto('/benchmark?scenario=read');
  await openTechnicalReport(page);
  const start=page.getByRole('button',{name:'Запустить сравнение'});
  await expect(start).toBeEnabled();
  await openAdvanced(page);
  await page.getByLabel('Запросов на каждый этап').fill('100');
  await page.getByLabel('Сценарий нагрузки').selectOption('basic');
  await page.getByLabel('Режим нагрузки').selectOption('unlimited');
  await openNetwork(page);
  await page.getByLabel('Сетевой сценарий').selectOption('local');
  const pick=page.getByLabel('Выбор профилей');
  const recorded:Run[]=[];
  for(const pattern of ['distinct','distinct','uniform','hot'] as const){
    await pick.selectOption(pattern);
    const previous=await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;
    await start.click();
    await expect.poll(async()=>{const r=await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;return r.id!==previous.id&&r.state==='done'&&r.settings.access_pattern===pattern;},{timeout:20000}).toBe(true);
    const result=await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;
    expect(result.workload_plan).toMatchObject({trace_version:'pcg-profile-id-v1',requests:100,access_pattern:pattern});
    const plan=result.workload_plan!;
    expect(plan.trace_sha256).toMatch(/^[a-f0-9]{64}$/);
    expect(plan.unique_profiles+plan.repeat_requests).toBe(100);
    expect(result.total).toBe(plan.unique_profiles+300);
    expect(result.results?.every(r=>r.requests===100&&r.success===100&&r.errors===0&&r.db_selects===r.pg_selects)).toBe(true);
    expect(result.results?.find(r=>r.mode==='warm')?.pg_selects).toBe(0);
    if(pattern==='distinct'){
      expect(plan.unique_profiles).toBe(100);
      expect(plan.repeat_requests).toBe(0);
      expect(result.results?.find(r=>r.mode==='cold')?.pg_selects).toBe(100);
      expect(result.results?.find(r=>r.mode==='cold')?.hits).toBe(0);
    }
    await expect(page.locator('.workload-plan-summary')).toContainText(plan.trace_sha256.slice(0,10));
    recorded.push(result);
    await expect(start).toBeEnabled();
  }
  expect(recorded[0]!.workload_plan?.trace_sha256).toBe(recorded[1]!.workload_plan?.trace_sha256);
  expect(recorded[2]!.workload_plan?.trace_sha256).not.toBe(recorded[0]!.workload_plan?.trace_sha256);
  expect(recorded[3]!.workload_plan?.trace_sha256).not.toBe(recorded[2]!.workload_plan?.trace_sha256);
  await page.locator('.workload-plan-summary summary').click();
  await expect(page.locator('.workload-fingerprint')).toContainText(recorded[3]!.workload_plan!.trace_sha256);
  if(capture){await page.screenshot({path:join(capture,'workload-plan.png')});await writeFile(join(capture,'workload-runs.json'),JSON.stringify(recorded,null,2));}
  await page.locator('.workload-plan-summary summary').click();
  await page.getByRole('button',{name:/Журнал прогонов/}).click();
  const dialog=page.getByRole('dialog',{name:'Журнал прогонов'});
  await dialog.getByLabel('Сравнить A с другим прогоном (B)').selectOption(recorded[0]!.id!);
  await expect(dialog.locator('.archive-comparison-note')).toContainText('Параметры нагрузки отличаются');
  await dialog.locator('.history-item').filter({hasText:'#'+recorded[1]!.id!.slice(0,8)}).click();
  await dialog.getByLabel('Сравнить A с другим прогоном (B)').selectOption(recorded[0]!.id!);
  await expect(dialog.locator('.archive-comparison-note')).toContainText('План нагрузки совпадает');
  if(capture)await page.screenshot({path:join(capture,'workload-journal-compare.png')});
  await page.keyboard.press('Escape');
  await page.setViewportSize({width:390,height:844});
  await page.getByRole('button',{name:'Сменить тему'}).click();
  await page.locator('.workload-plan-summary summary').click();
  expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(390);
  if(capture){await page.locator('.workload-plan-summary').scrollIntoViewIfNeeded();await page.screenshot({path:join(capture,'workload-mobile.png')});}
  await page.getByRole('button',{name:'Переключить на английский'}).click();
  await expect(page.getByLabel('Key access')).toHaveValue('hot');
  await expect(page.locator('.workload-plan-summary')).toContainText('Recorded workload plan');
});
