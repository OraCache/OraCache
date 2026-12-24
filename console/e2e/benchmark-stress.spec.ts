import {expect,test} from '@playwright/test';
import {mkdir,writeFile} from 'node:fs/promises';
import {join} from 'node:path';
import type {Run} from '../src/benchmark';
import type {StressStats} from '../src/benchmark-stress-types';
import {downloadRawRecord} from './download-record';

test.skip(process.env.CONSOLE_TEST_NATIVE_STRESS!=='1','Isolated synthetic validation only; runs actual native Gateway workload');
test.use({viewport:{width:1480,height:940},video:{mode:'on',size:{width:1480,height:940}},reducedMotion:'no-preference'});
const conserve=(s:StressStats,planned:number)=>{
  expect(s.scheduled+s.not_scheduled).toBe(planned);expect(s.started+s.dropped).toBe(s.scheduled);
  expect(s.success+s.errors+s.cancelled).toBe(s.started);expect(s.in_flight??0).toBe(0);
  expect((s.late_dropped??0)+(s.capacity_dropped??0)).toBe(s.dropped);
};
test('native concurrent GET and PUT on actual Gateway, rate bounds and exact export',async({page},info)=>{
  const regional=process.env.CONSOLE_TEST_REGIONAL_BENCHMARK==='1';
  const capture=process.env.CONSOLE_SCREENSHOTS??info.outputPath('stress');await mkdir(capture,{recursive:true});
  await page.addInitScript(()=>{localStorage.setItem('oracache-language','ru');localStorage.setItem('oracache-theme','dark');});
  await page.goto('/benchmark?scenario=stress');
  const start=page.getByRole('button',{name:'Запустить стресс-тест',exact:true});
  const topology=await(await page.request.get('/api/v1/benchmark/topology')).json();
  expect(topology.ready).toBe(true);expect(topology.regions.length).toBe(regional?3:1);
  await expect(start).toBeEnabled();await page.getByRole('button',{name:'10 000 / 500',exact:true}).click();await expect(page.locator('input[name="stress_read_rps"]')).toHaveValue('10000');await expect(page.locator('input[name="stress_write_rps"]')).toHaveValue('500');
  await page.screenshot({path:join(capture,'stress-config.png')});
  await page.getByRole('button',{name:'Короткая проверка',exact:true}).click();
  if(regional){await page.locator('.stress-region-choice').filter({hasText:'region-b'}).getByRole('checkbox').check();await page.locator('.stress-region-choice').filter({hasText:'region-c'}).getByRole('checkbox').check();}
  await expect(start).toBeEnabled();await start.click();
  await expect(page.getByRole('button',{name:'Остановить прогон',exact:true})).toBeVisible();
  await expect.poll(async()=>{const r:Run=await(await page.request.get('/api/v1/benchmark/runs/current')).json();return r.stress?.read.started??0;},{timeout:55_000}).toBeGreaterThan(0);
  await page.locator('.stress-instrument').scrollIntoViewIfNeeded();
  await page.screenshot({path:join(capture,'stress-live.png')});
  await expect.poll(async()=>{const r:Run=await(await page.request.get('/api/v1/benchmark/runs/current')).json();return r.state;},{timeout:30_000}).toBe('done');
  const run:Run=await(await page.request.get('/api/v1/benchmark/runs/current')).json();expect(run.settings.scenario).toBe('stress');expect(run.topology_status).toBe('matched');expect(run.stress?.write_region).toBe('region-a');expect(run.stress?.read_regions).toHaveLength(regional?3:1);
  const stats=run.stress!;conserve(stats.read,600);conserve(stats.write,60);expect(stats.read.success).toBeGreaterThan(0);expect(stats.write.success).toBeGreaterThan(0);expect(stats.read.errors).toBe(0);expect(stats.write.errors).toBe(0);expect(stats.read.not_scheduled).toBe(0);expect(stats.write.not_scheduled).toBe(0);expect(stats.protocol).toBe('native-grpc-open-loop-v2');expect(run.results).toEqual([]);
  const exact=page.locator('.stress-exact');await exact.locator('summary').click();
  expect(JSON.parse(await downloadRawRecord(page,exact)).id).toBe(run.id);
  await page.screenshot({path:join(capture,'stress-results.png'),fullPage:true});
  const raw=await(await page.request.get(`/api/v1/benchmark/runs/${run.id}`)).text();await writeFile(join(capture,'stress-run.json'),raw);
  await page.goto(`/benchmark?scenario=stress&archive=${run.id}`);const journal=page.getByRole('dialog',{name:'Журнал прогонов'});await expect(journal).toBeVisible();await expect(journal.locator('.stress-results')).toBeVisible();
  const pending=page.waitForEvent('download');await journal.getByRole('button',{name:'Скачать HTML-отчёт',exact:true}).click();const report=await pending;await report.saveAs(join(capture,'stress-report.html'));
  await journal.getByRole('button',{name:'Повторить настройки',exact:true}).click();await expect(journal).not.toBeVisible();await expect(page.locator('input[name="stress_read_rps"]')).toHaveValue('200');
  expect((await(await page.request.get('/api/v1/benchmark/runs/current')).json()).id).toBe(run.id);
  await page.setViewportSize({width:320,height:780});expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(320);await page.screenshot({path:join(capture,'stress-mobile.png')});
  await page.getByRole('button',{name:'Переключить на английский'}).click();await page.getByRole('button',{name:'Cycle theme'}).click();await expect(page.getByRole('button',{name:'Start stress test',exact:true})).toBeVisible();expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(320);
  await page.setViewportSize({width:1480,height:940});await page.getByRole('button',{name:'Profile reads',exact:true}).click();await page.locator('input[name="rps"]').fill('10000');await page.locator('input[name="requests"]').fill('1000');await page.locator('input[name="concurrency"]').fill('8');await expect(page.getByRole('button',{name:'Compare modes',exact:true})).toBeEnabled();await page.screenshot({path:join(capture,'http-target-10000.png')});
});
