import {openAdvanced,openNetwork} from './benchmark-controls';
import {expect,test} from '@playwright/test';
import {mkdir,writeFile} from 'node:fs/promises';
import {join} from 'node:path';
import type { Run } from '../src/benchmark';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK!=='1'&&process.env.CONSOLE_TEST_REGIONAL_BENCHMARK!=='1','Dedicated demo journal only');
test.use({viewport:{width:1480,height:1000},reducedMotion:'reduce'});
test('retains the actual archived experiment and saves new terminal evidence in the local journal',async({page})=>{
  const regional=process.env.CONSOLE_TEST_REGIONAL_BENCHMARK==='1';
  const port=regional?'4089':'4088';
  const capture=process.env.CONSOLE_SCREENSHOTS;
  if(capture)await mkdir(capture,{recursive:true});
  const history=await(await page.request.get('/api/v1/benchmark/runs/history')).json() as Run[];
  const status=await(await page.request.get('/api/v1/benchmark/runs/history/status')).json();
  expect(status).toEqual({persistent:true,saved_runs:history.length});
  const old=history.find(r=>r.id===process.env.CONSOLE_EXPECT_ARCHIVE_ID)??history[0];
  expect(old).toBeTruthy();
  if(process.env.CONSOLE_EXPECT_ARCHIVE_ID)expect(old?.id).toBe(process.env.CONSOLE_EXPECT_ARCHIVE_ID);
  await page.goto('/settings');
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  await page.goto(`/benchmark?scenario=${old!.settings.scenario??'read'}&archive=${old!.id}`);
  const journal=page.getByRole('dialog',{name:'Журнал прогонов'});
  await expect(journal).toBeVisible();
  await expect(journal).toContainText('сохраняются локально после перезапуска');
  await expect(journal.locator('.history-storage-status')).toContainText(`${history.length}/8`);
  await expect(journal.locator('.history-item[aria-pressed=true]')).toContainText('#'+old!.id!.slice(0,8));
  await expect(journal.getByRole('button',{name:'Скачать HTML-отчёт'})).toBeVisible();
  if(process.env.CONSOLE_JOURNAL_CHECK_ONLY==='1'){
    const current=await(await page.request.get('/api/v1/benchmark/runs/current')).json();
    expect(current.state).toBe('idle');
    if(capture)await page.screenshot({path:join(capture,`journal-restored-${port}.png`)});
    return;
  }
  await journal.getByRole('button',{name:'Закрыть журнал'}).click();
  await page.goto('/benchmark?scenario='+(regional?'replication':'read'));
  if(regional){
    await expect(page.getByRole('button',{name:'Проверить репликацию'})).toBeEnabled();
    await page.getByLabel('Последовательных записей').fill('4');
    await openNetwork(page);
    await page.getByRole('combobox',{name:'Сетевой сценарий репликации',exact:true}).selectOption('regional');
  }else{
    await expect(page.getByRole('button',{name:'Запустить сравнение'})).toBeEnabled();
    await openAdvanced(page);
    await page.getByLabel('Запросов на каждый этап').fill('100');
    await page.getByLabel('Сценарий нагрузки').selectOption('basic');
    await page.getByLabel('Режим нагрузки').selectOption('unlimited');
    await openNetwork(page);
    await page.getByRole('combobox',{name:'Сетевой сценарий',exact:true}).selectOption('local');
  }
  const start=page.waitForResponse(r=>r.request().method()==='POST'&&r.url().endsWith('/api/v1/benchmark/runs'));
  await page.getByRole('button',{name:regional?'Проверить репликацию':'Запустить сравнение'}).click();
  const begun=await(await start).json() as Run;
  expect(begun.id).toBeTruthy();
  await expect.poll(async()=>{const r=await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;return r.id===begun.id&&r.state==='done';},{timeout:20000}).toBe(true);
  const run=await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;
  if(regional){expect(run.write_ack).toMatchObject({attempted:4,success:4,errors:0});expect(run.replication_results?.every(r=>r.delivered===4&&r.mismatches===0&&r.timeouts===0)).toBe(true);}
  else expect(run.results?.every(r=>r.success===100&&r.errors===0&&r.db_selects===r.pg_selects)).toBe(true);
  const saved=await(await page.request.get('/api/v1/benchmark/runs/history/status')).json();
  expect(saved).toEqual({persistent:true,saved_runs:Math.min(8,history.length+1)});
  const archived=await(await page.request.get(`/api/v1/benchmark/runs/${run.id}`)).json();
  expect(archived).toEqual(run);
  await page.getByRole('button',{name:/Журнал прогонов/}).click();
  await expect(journal.locator('.history-storage-status')).toContainText(`${saved.saved_runs}/8`);
  await expect(journal.locator('.history-item').first()).toContainText('#'+run.id!.slice(0,8));
  if(capture){await writeFile(join(capture,`journal-new-${port}.json`),JSON.stringify(run,null,2));await page.screenshot({path:join(capture,`journal-saved-${port}.png`)});}
});
