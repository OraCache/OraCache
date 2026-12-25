import {openAdvanced,openNetwork,openTechnicalReport} from './benchmark-controls';
import {downloadRawRecord} from './download-record';
import {expect,test} from '@playwright/test';
import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import type { Run } from '../src/benchmark';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK!=='1','Run on dedicated profile demo');
test.use({viewport:{width:1440,height:950},video:{mode:'on',size:{width:1440,height:950}},reducedMotion:'reduce'});
test('renders real PostgreSQL execution and buffer counters with phase-boundary semantics',async({page})=>{
  const capture=process.env.CONSOLE_SCREENSHOTS;
  if(capture)await mkdir(capture,{recursive:true});
  await page.goto('/settings');
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  await page.goto('/benchmark?scenario=read');
  await openAdvanced(page);
  await page.getByLabel('Сценарий нагрузки').selectOption('overview');
  await page.getByLabel('Выбор профилей').selectOption('hot');
  await page.getByLabel('Запросов на каждый этап').fill('240');
  await page.getByLabel('Режим нагрузки').selectOption('fixed');
  await page.getByLabel('Чтение, запр./с').fill('80');
  await openNetwork(page);
  await page.getByLabel('Сетевой сценарий').selectOption('remote_db');
  const start=page.getByRole('button',{name:'Запустить сравнение'});
  await expect(start).toBeEnabled();
  await start.click();
  await openTechnicalReport(page);
  const work=page.locator('.pg-work-panel');
  await expect(work).toBeVisible({timeout:20000});
  await expect(work.locator('.pg-work-row.direct[data-measured=true]')).toHaveCount(2);
  await expect(page.locator('.cockpit-observation-label')).toHaveText('Сравнение завершено',{timeout:30000});
  await expect(page.locator('.cockpit-stages [data-stage="finish"]')).toHaveAttribute('data-state','done');
  const run=await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;
  expect(run.state).toBe('done');
  expect(run.results?.length).toBe(3);
  for(const phase of run.results??[]){
    expect(phase.success).toBe(240);
    expect(phase.errors).toBe(0);
    expect(phase.pg_work_issue).toBeUndefined();
    expect(phase.pg_work).toBeTruthy();
    expect(phase.pg_work?.rows).toBe(phase.pg_selects);
    expect(phase.db_selects).toBe(phase.pg_selects);
  }
  expect(run.results?.[0]?.pg_work?.execution_ms).toBeGreaterThan(0);
  expect(run.results?.[0]?.pg_work?.shared_blks_hit).toBeGreaterThan(0);
  expect(run.results?.[2]?.pg_selects).toBe(0);
  expect(run.results?.[2]?.pg_work).toEqual({execution_ms:0,shared_blks_hit:0,shared_blks_read:0,rows:0,temp_blks_read:0,temp_blks_written:0});
  await expect(work.locator('.pg-work-row.warm[data-measured=true]')).toHaveCount(2);
  await expect(work.locator('.pg-work-row.warm b')).toHaveText(['0','0']);
  await expect(page.locator('.pg-live-delta')).toContainText('−100,0%');
  if(capture){await work.scrollIntoViewIfNeeded();await page.screenshot({path:join(capture,'pgwork-chart.png')});await writeFile(join(capture,'pgwork-run.json'),JSON.stringify(run,null,2));}
  await page.getByText('Результаты измерений',{exact:true}).click();
  await expect(page.getByRole('rowheader',{name:'Выполнение SQL (мс всего)'})).toBeVisible();
  await expect(page.getByRole('rowheader',{name:'Чтения shared buffers'})).toBeVisible();
  await expect(page.getByRole('rowheader',{name:'Статус счётчиков работы БД'})).toBeVisible();
  const raw=await downloadRawRecord(page);
  expect(JSON.parse(raw)).toEqual(run);
  if(capture){await page.locator('.bench-record').scrollIntoViewIfNeeded();await page.screenshot({path:join(capture,'pgwork-exact.png')});}
  await page.setViewportSize({width:390,height:844});
  await page.getByRole('button',{name:'Сменить тему'}).click();
  expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(390);
  await work.scrollIntoViewIfNeeded();
  if(capture)await page.screenshot({path:join(capture,'pgwork-mobile.png')});
  await page.getByRole('button',{name:'Переключить на английский'}).click();
  await expect(work).toContainText('not CPU or HTTP latency');
  expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(390);
});
