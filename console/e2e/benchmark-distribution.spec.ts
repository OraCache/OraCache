import {openAdvanced,openNetwork,openTechnicalReport} from './benchmark-controls';
import {expect,test} from '@playwright/test';
import {mkdir,readFile,writeFile} from 'node:fs/promises';
import {join} from 'node:path';
import type { Run } from '../src/benchmark';
import {latencyBounds} from '../src/benchmark-latency';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK!=='1'&&process.env.CONSOLE_TEST_REGIONAL_BENCHMARK!=='1','Dedicated demo only');
test.use({viewport:{width:1440,height:950},video:{mode:'on',size:{width:1440,height:950}},reducedMotion:'no-preference'});
test('renders exact measured latency shares, not synthesized percentiles',async({page})=>{
  const regional=process.env.CONSOLE_TEST_REGIONAL_BENCHMARK==='1';
  const port=regional?'4089':'4088';
  const capture=process.env.CONSOLE_SCREENSHOTS;
  if(capture)await mkdir(capture,{recursive:true});
  await page.goto('/settings');
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  await page.goto('/benchmark?scenario=read');
  await openAdvanced(page);
  await page.getByLabel('Запросов на каждый этап').fill(regional?'100':'240');
  await page.getByLabel('Сценарий нагрузки').selectOption('overview');
  await page.getByLabel('Режим нагрузки').selectOption('fixed');
  await page.getByLabel('Чтение, запр./с').fill('80');
  await openNetwork(page);
  await page.getByLabel('Сетевой сценарий').selectOption(regional?'local':'remote_db');
  const start=page.getByRole('button',{name:'Запустить сравнение'});
  await expect(start).toBeEnabled();
  await start.click();
  await openTechnicalReport(page);
  const panel=page.locator('.latency-distribution');
  await expect(panel).toBeVisible({timeout:30000});
  if(capture){await panel.scrollIntoViewIfNeeded();await page.screenshot({path:join(capture,`distribution-live-${port}.png`)});}
  await expect(page.locator('.cockpit-observation-label')).toHaveText('Сравнение завершено',{timeout:30000});
  await expect(page.locator('.cockpit-stages [data-stage="finish"]')).toHaveAttribute('data-state','done');
  const run=await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;
  expect(run.state).toBe('done');
  expect(run.results?.length).toBe(3);
  const slider=panel.getByRole('slider');
  const selectThreshold=async(index:number)=>{await slider.press('Home');for(let i=0;i<index;i++)await slider.press('ArrowRight');};
  for(const index of [7,10,4,16]){
    await selectThreshold(index);
    await expect(slider).toHaveAttribute('aria-valuetext',`≤ ${latencyBounds[index]!.toLocaleString('ru-RU',{maximumFractionDigits:3})} мс`);
    for(const result of run.results??[]){
      const d=result.latency_distribution!;
      expect(d.version).toBe('http-latency-v1');
      expect(d.sample_count).toBe(result.success);
      expect(d.buckets.at(-1)!.cumulative+d.overflow).toBe(result.success);
      expect(d.buckets.map(b=>b.le_ms)).toEqual([...latencyBounds]);
      const count=d.buckets[index]!.cumulative;
      const row=panel.locator(`[data-distribution="${result.mode}"]`);
      await expect(row.locator('strong')).toHaveText((100*count/d.sample_count).toLocaleString('ru-RU',{maximumFractionDigits:1})+'%');
      await expect(row).toContainText(`${count} / ${d.sample_count} ответов`);
    }
  }
  await selectThreshold(7);
  if(capture){await panel.scrollIntoViewIfNeeded();await page.screenshot({path:join(capture,`distribution-final-${port}.png`)});await writeFile(join(capture,`distribution-run-${port}.json`),JSON.stringify(run,null,2));}
  await panel.getByText('Точные накопленные количества',{exact:true}).click();
  const exact=panel.getByRole('row').filter({has:page.getByRole('rowheader',{name:'16 мс',exact:true})});
  await expect(exact.locator('td')).toHaveText(run.results!.map(r=>String(r.latency_distribution!.buckets[7]!.cumulative)));
  const download=page.waitForEvent('download');
  await page.getByRole('button',{name:'Скачать HTML-отчёт'}).click();
  const report=await readFile((await (await download).path())!,'utf8');
  expect(report).toContain('HTTP-ответы ≤ 16 мс');
  expect(report).toContain('Точное распределение задержек');
  expect(report).toContain('latency_distribution');
  await panel.getByText('Точные накопленные количества',{exact:true}).click();
  await page.setViewportSize({width:320,height:780});
  await page.getByRole('button',{name:'Сменить тему'}).click();
  expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(320);
  await panel.scrollIntoViewIfNeeded();
  if(capture)await page.screenshot({path:join(capture,`distribution-mobile-${port}.png`)});
  await page.getByRole('button',{name:'Переключить на английский'}).click();
  await expect(panel).toContainText('Latency distribution');
  expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(320);
});
