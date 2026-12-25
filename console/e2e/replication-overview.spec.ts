import {expect,test} from '@playwright/test';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import type { Run } from '../src/benchmark';

test.use({viewport:{width:1480,height:1000},reducedMotion:'reduce'});
test('shows the latest real archived probe and deep-links to its exact write evidence',async({page})=>{
  test.skip(process.env.CONSOLE_TEST_REGIONAL_BENCHMARK!=='1','Regional demo and a prior real probe are required');
  const capture=process.env.CONSOLE_SCREENSHOTS;
  if(capture)await mkdir(capture,{recursive:true});
  const history=await(await page.request.get('/api/v1/benchmark/runs/history')).json() as Run[];
  const recorded=history.find(r=>r.settings.scenario==='replication');
  expect(recorded).toBeTruthy();
  await page.goto('/settings');
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  await page.goto('/replication');
  const probe=page.locator('.replication-probe-overview');
  await expect(probe).toContainText('#'+recorded!.id!.slice(0,8));
  await expect(probe).toContainText('сохранённый результат, не текущий мониторинг');
  await expect(probe).toContainText('От ACK master до локальной проверки');
  await expect(probe.locator('.probe-row')).toHaveCount(recorded!.replication_results!.length);
  for(const sample of recorded!.replication_results!){
    const row=probe.locator(`.probe-row[data-target="${sample.region}"]`);
    await expect(row).toContainText(`${sample.delivered}/${sample.attempted}`);
    await expect(row).toContainText(sample.p95_ms.toLocaleString('ru-RU',{maximumFractionDigits:2}));
    await expect(row).toContainText(`Добавленная RTT: ${recorded!.settings.network!.replication_rtt_ms![sample.region]}`);
  }
  await expect(page.getByText('Prometheus · Не настроено')).toBeVisible();
  await expect(page.getByText('Пока нет метрик репликации.')).toBeVisible();
  if(capture)await page.screenshot({path:join(capture,'replication-recorded.png')});
  await probe.getByRole('link',{name:'Открыть детали каждой записи'}).click();
  await expect(page).toHaveURL(new RegExp(`/benchmark\\?scenario=replication&archive=${recorded!.id}`));
  const journal=page.getByRole('dialog',{name:'Журнал прогонов'});
  await expect(journal).toBeVisible();
  await expect(journal.locator('.history-item[aria-pressed=true]')).toContainText('#'+recorded!.id!.slice(0,8));
  await expect(journal.locator('.trace-cell[data-state=delivered]').first()).toBeVisible();
  if(capture)await page.screenshot({path:join(capture,'replication-recorded-trace.png')});
  await journal.getByRole('button',{name:'Закрыть журнал'}).click();
  await expect(journal).not.toBeVisible();
  await expect(page).not.toHaveURL(/archive=/);
  await page.goto('/benchmark?scenario=replication&archive='+'0'.repeat(32));
  await expect(journal).toContainText('Этот сохранённый прогон больше недоступен');
  await expect(journal.locator('.history-item[aria-pressed=true]')).toHaveCount(0);
  await journal.getByRole('button',{name:'Закрыть журнал'}).click();
  await page.goto('/replication');
  await page.setViewportSize({width:390,height:844});
  await page.getByRole('button',{name:'Сменить тему'}).click();
  await expect(probe).toContainText('Подтверждённая доставка');
  expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(390);
  if(capture){await probe.locator('.probe-chart').scrollIntoViewIfNeeded();await page.screenshot({path:join(capture,'replication-recorded-mobile.png')});}
  await page.getByRole('button',{name:'Переключить на английский'}).click();
  await expect(probe).toContainText('From master ACK to local verification');
});

test('does not present a single region as completed replication',async({page})=>{
  test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK!=='1','Default single-region demo required');
  await page.goto('/replication');
  const probe=page.locator('.replication-probe-overview');
  await expect(probe).toContainText('No recorded replication probe');
  await expect(probe).toContainText('at least two regions');
  await expect(probe.locator('.probe-row')).toHaveCount(0);
  await expect(page.getByText('No replication series available.')).toBeVisible();
});
