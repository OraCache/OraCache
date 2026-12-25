import {expect,test} from '@playwright/test';
import {mkdir} from 'node:fs/promises';
import {join} from 'node:path';
import type {Run} from '../src/benchmark';
import {sameRequestPlan} from '../src/benchmark-repeatability';
import {downloadRawRecord} from './download-record';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK!=='1'&&process.env.CONSOLE_TEST_REGIONAL_BENCHMARK!=='1','Dedicated real demos with archived runs');
test.use({viewport:{width:1480,height:940},reducedMotion:'reduce'});
test('keeps archive primary comparisons compact and every recorded field available',async({page})=>{
  const regional=process.env.CONSOLE_TEST_REGIONAL_BENCHMARK==='1',port=regional?'4089':'4088';
  const capture=process.env.CONSOLE_SCREENSHOTS;
  if(capture)await mkdir(capture,{recursive:true});
  const scenario=regional?'replication':'read';
  const entries=await(await page.request.get('/api/v1/benchmark/runs/history')).json() as Run[];
  const eligible=entries.filter(r=>r.state==='done'&&(r.settings.scenario??'read')===scenario);
  const a=regional?eligible[0]:eligible.find(r=>r.settings.requests===300&&r.settings.network?.db_rtt_ms===60);
  expect(a?.id).toBeTruthy();
  const b=regional?eligible.find(r=>r.id!==a!.id&&sameRequestPlan(a!,r)):eligible.find(r=>r.settings.requests===300&&r.settings.network?.db_rtt_ms===0&&sameRequestPlan(a!,r));
  expect(b?.id).toBeTruthy();
  await page.goto('/settings');
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  await page.goto('/benchmark?scenario='+scenario+'&archive='+a!.id);
  const journal=page.getByRole('dialog',{name:'Журнал прогонов'});
  await expect(journal).toBeVisible();
  await expect(journal.locator('.history-item').filter({hasText:'#'+a!.id!.slice(0,8)})).toHaveAttribute('aria-pressed','true');
  await expect(journal.locator('.archive-full-config').first()).not.toHaveAttribute('open','');
  await expect(journal.locator('.archive-facts-strip').first()).toBeVisible();
  const compare=journal.getByLabel('Сравнить A с другим прогоном (B)');
  await compare.selectOption(b!.id!);
  const chart=journal.locator('.comparison-chart');
  await expect(chart).toBeVisible();
  await expect(journal.getByRole('button',{name:'Скачать отчёт A/B',exact:true})).toBeVisible();
  const exact=journal.locator('.archive-comparison-exact');
  await expect(exact).not.toHaveAttribute('open','');
  await expect(exact.getByRole('table')).not.toBeVisible();
  await chart.scrollIntoViewIfNeeded();
  const listRect=await journal.locator('.history-list').boundingBox();
  const modalRect=await journal.boundingBox();
  expect(listRect!.y).toBeGreaterThanOrEqual(modalRect!.y);
  expect(listRect!.y+80).toBeLessThan(modalRect!.y+modalRect!.height);
  if(capture)await page.screenshot({path:join(capture,'journal-compact-'+port+'.png')});
  await exact.locator('summary').click();
  await expect(exact.getByRole('table',{name:'Точные значения A/B'})).toBeVisible();
  await exact.locator('summary').click();
  const configurations=journal.locator('.archive-full-config');
  await expect(configurations).toHaveCount(2);
  for(let i=0;i<2;i++){
    const c=configurations.nth(i);
    await c.locator('summary').first().click();
    await expect(c.locator('dl')).toContainText('Завершено');
    await c.locator('.topology-observation').first().locator('summary').click();
    await expect(c.getByRole('table',{name:'Наблюдения Raft-групп'})).toBeVisible();
    await expect(c.getByRole('table',{name:'Карты Gateway'})).toBeVisible();
    await c.locator('summary').first().click();
  }
  if(!regional){
    await journal.getByText('Результаты измерений',{exact:true}).click();
    const raw=await downloadRawRecord(page,journal);
    expect(JSON.parse(raw).id).toBe(a!.id);
  }
  await page.setViewportSize({width:320,height:780});
  await chart.scrollIntoViewIfNeeded();
  expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(320);
  expect(await journal.locator('.history-layout').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(320);
  if(capture)await page.screenshot({path:join(capture,'journal-mobile-'+port+'.png')});
  await page.keyboard.press('Escape');
  await expect(journal).not.toBeVisible();
  await expect(page.getByRole('button',{name:/Журнал прогонов/})).toBeFocused();
  if(regional){
    await page.getByText('Методика прогона',{exact:true}).click();
    const method=page.locator('.bench-method');
    await expect(method).toContainText('записи gRPC через Gateway master');
    await expect(method).not.toContainText('Общий прогресс включает подготовку БД');
  }
  await page.getByRole('button',{name:'Переключить на английский'}).click();
  await page.getByRole('button',{name:'Cycle theme'}).click();
  await page.goto('/benchmark?scenario='+scenario+'&archive='+a!.id);
  await expect(page.getByRole('dialog',{name:'Run journal'})).toBeVisible();
  await expect(page.getByText('Full recorded configuration',{exact:true}).first()).toBeVisible();
  expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(320);
});
