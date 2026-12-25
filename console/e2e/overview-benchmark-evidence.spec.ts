import {expect,test} from '@playwright/test';
import {mkdir} from 'node:fs/promises';
import {join} from 'node:path';
import type {Run} from '../src/benchmark';
import {latestArchivedExperiment} from '../src/overview-benchmark-evidence';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK!=='1'&&process.env.CONSOLE_TEST_REGIONAL_BENCHMARK!=='1','Dedicated real demos; read-only archive');
test.use({viewport:{width:1480,height:940}});
test('overview shows last actual recorded evidence and links its exact archived run',async({page})=>{
  const regional=process.env.CONSOLE_TEST_REGIONAL_BENCHMARK==='1',port=regional?'4089':'4088';
  const capture=process.env.CONSOLE_SCREENSHOTS;
  if(capture)await mkdir(capture,{recursive:true});
  const entries=await(await page.request.get('/api/v1/benchmark/runs/history')).json() as Run[];
  const read=latestArchivedExperiment(entries,'read'),replication=latestArchivedExperiment(entries,'replication');
  expect(read?.id).toBeTruthy();
  if(regional)expect(replication?.id).toBeTruthy();
  await page.goto('/settings');
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  await page.goto('/overview');
  const lab=page.locator('.overview-lab-evidence');
  const readCard=lab.locator('[data-scenario="read"]');
  await expect(readCard).toContainText('#'+read!.id!.slice(0,8));
  await expect(readCard.getByRole('link',{name:'Открыть запись'})).toHaveAttribute('href','/benchmark?scenario=read&archive='+read!.id);
  const local=(n:number)=>n.toLocaleString('ru-RU',{maximumFractionDigits:2});
  const direct=read!.results?.find(r=>r.mode==='direct'),warm=read!.results?.find(r=>r.mode==='warm');
  if(direct&&warm){
    await expect(readCard).toContainText(local(direct.p95_ms));
    await expect(readCard).toContainText(local(warm.p95_ms));
    await expect(readCard).toContainText(direct.pg_selects.toLocaleString('ru-RU'));
  }
  if(regional){
    const repl=lab.locator('[data-scenario="replication"]');
    await expect(repl).toContainText('#'+replication!.id!.slice(0,8));
    for(const result of replication!.replication_results??[])await expect(repl).toContainText(result.region);
    await expect(repl.getByRole('link',{name:'Открыть запись'})).toHaveAttribute('href','/benchmark?scenario=replication&archive='+replication!.id);
  }
  await expect(lab).toContainText('не текущая телеметрия кластера');
  if(capture)await page.screenshot({path:join(capture,'overview-evidence-'+port+'.png')});
  await readCard.getByRole('link',{name:'Открыть запись'}).click();
  await expect(page.getByRole('dialog',{name:'Журнал прогонов'})).toBeVisible();
  await expect(page.locator('.history-item[aria-pressed=true]')).toContainText('#'+read!.id!.slice(0,8));
  await page.keyboard.press('Escape');
  await page.goto('/overview');
  await page.setViewportSize({width:320,height:780});
  await page.getByRole('button',{name:'Переключить на английский'}).click();
  await page.getByRole('button',{name:'Cycle theme'}).click();
  await expect(lab).toContainText('not live cluster telemetry');
  expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(320);
  if(capture){await lab.scrollIntoViewIfNeeded();await page.screenshot({path:join(capture,'overview-evidence-mobile-'+port+'.png')});}
});
