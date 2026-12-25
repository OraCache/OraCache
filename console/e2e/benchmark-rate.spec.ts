import {openAdvanced,openNetwork,openTechnicalReport,setManualConcurrency} from './benchmark-controls';
import {networkEvidence} from '../src/benchmark-network-evidence';
import {downloadRawRecord} from './download-record';
import { expect, test } from '@playwright/test';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import type { Run } from '../src/benchmark';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK !== '1', 'Run on dedicated profile benchmark stack');
test.use({viewport:{width:1440,height:950}, reducedMotion:'no-preference', video:{mode:'on',size:{width:1440,height:950}}});

test('switches fixed and unlimited dispatch while retaining the same workload and counters', async({page})=>{
  const capture=process.env.CONSOLE_SCREENSHOTS;
  if(capture) await mkdir(capture,{recursive:true});
  await page.goto('/settings');
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  await page.getByRole('link',{name:'Тест кэша',exact:true}).click();
  await openAdvanced(page);
  const mode=page.getByLabel('Режим нагрузки');
  const target=page.getByLabel('Чтение, запр./с');
  const start=page.getByRole('button',{name:'Запустить сравнение'});
  await expect(start).toBeEnabled();
  await page.getByLabel('Запросов на каждый этап').fill('400');
  await setManualConcurrency(page);
  await page.getByLabel('Параллельные запросы').fill('8');
  await page.getByLabel('Сценарий нагрузки').selectOption('basic');
  await openNetwork(page);
  await page.getByLabel('Сетевой сценарий').selectOption('local');
  await mode.selectOption('fixed');
  await target.fill('200');
  const details=page.locator('.cockpit-details-drawer');
  await openTechnicalReport(page);
  const results:Run[]=[];
  for(const rate of ['fixed','unlimited'] as const) {
    await mode.selectOption(rate);
    if(rate==='unlimited'){
      await expect(target).toBeDisabled();
      await expect(target).toHaveValue('');
    }else{
      await expect(target).toBeEnabled();
      await expect(target).toHaveValue('200');
    }
    const response=page.waitForResponse(r=>r.url().endsWith('/api/v1/benchmark/runs')&&r.request().method()==='POST');
    await start.click();
    expect((await response).status()).toBe(202);
    await expect.poll(async()=>{const r=await page.request.get('/api/v1/benchmark/runs/current');return (await r.json()).state;},{timeout:25_000}).toBe('done');
    await expect(page.locator('.cockpit-observation-label')).toHaveText('Сравнение завершено',{timeout:25_000});
    const reply=await page.request.get('/api/v1/benchmark/runs/current');
    expect(reply.ok()).toBe(true);
    const run=await reply.json() as Run;
    results.push(run);
    expect(run.state).toBe('done');
    expect(networkEvidence(run)).toBe('verified');
    expect(run.topology_status).toBe('matched');
    expect(run.settings.rate_mode).toBe(rate);
    expect(run.settings.rps).toBe(rate==='unlimited'?0:200);
    expect(run.results?.map(v=>v.mode)).toEqual(['direct','cold','warm']);
    for(const result of run.results??[]){
      expect(result.requests).toBe(400);
      expect(result.success).toBe(400);
      expect(result.errors).toBe(0);
      expect(result.db_selects).toBe(result.pg_selects);
      if(rate==='fixed') expect(result.rps).toBeLessThanOrEqual(202);
    }
    expect(run.results?.[0]?.pg_selects).toBe(400);
    expect(run.results?.[2]?.pg_selects).toBe(0);
    expect(run.results?.[2]?.hits).toBe(400);
    for(const phase of ['direct','cold','warm'])await expect(page.locator('.cockpit-stages li[data-stage="'+phase+'"]')).toHaveAttribute('data-state','done');
    const gauge=page.locator('.cockpit-face[data-accent="teal"]');
    await expect(gauge.locator('.cockpit-dial-numbers strong')).toHaveAttribute('data-value',String(run.results![2]!.rps));
    if(rate==='unlimited'){
      await expect(gauge.locator('.cockpit-dial-target-value')).toHaveCount(0);
      await expect(gauge.locator('.cockpit-dial-target')).toHaveCount(0);
    }else{
      await expect(gauge.locator('.cockpit-dial-target-value')).toHaveText('200');
      await expect(gauge.locator('.cockpit-dial-target')).toBeVisible();
    }
    await details.getByRole('button',{name:'HTTP RPS',exact:true}).click();
    if(capture) await page.screenshot({path:join(capture,`rate-${rate}.png`),fullPage:true});
    const record=page.locator('.bench-record summary');
    await record.click();
    const raw=await downloadRawRecord(page);
    expect(JSON.parse(raw)).toEqual(run);
    await record.click();
  }
  expect(results[0]!.settings.requests).toBe(results[1]!.settings.requests);
  expect(results[0]!.settings.concurrency).toBe(results[1]!.settings.concurrency);
  expect(results[0]!.settings.seed).toBe(results[1]!.settings.seed);
  expect(results[0]!.settings.network).toEqual(results[1]!.settings.network);
  // On the dedicated local demo the unlimited generator should exceed the
  // intentionally low configured fixed-rate dispatch. No synthetic targets.
  expect(results[1]!.results![0]!.rps).toBeGreaterThan(results[0]!.results![0]!.rps);
  await mode.selectOption('fixed');
  await expect(target).toBeEnabled();
  await expect(target).toHaveValue('200');
  await mode.selectOption('unlimited');
  await page.setViewportSize({width:390,height:844});
  expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(390);
  await page.getByRole('button',{name:'Переключить на английский'}).click();
  await openAdvanced(page);
  await expect(page.getByLabel('Rate mode')).toHaveValue('unlimited');
  await expect(page.getByLabel('Read requests / sec')).toBeDisabled();
  console.log(JSON.stringify(results.map(r=>({settings:r.settings,results:r.results}))));
});
