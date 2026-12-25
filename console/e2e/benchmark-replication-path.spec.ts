import {openNetwork,selectBenchmarkMode} from './benchmark-controls';
import {expect,test} from '@playwright/test';
import {mkdir} from 'node:fs/promises';
import {join} from 'node:path';
import type { Run } from '../src/benchmark';

test.skip(process.env.CONSOLE_TEST_REGIONAL_BENCHMARK!=='1','Regional demo and prior replication measurement required');
test.setTimeout(35000);
test.use({viewport:{width:1480,height:1000},reducedMotion:'reduce'});
function luminance(hex:string){const parts=hex.trim().replace('#','').match(/../g)??[];const values=parts.map(p=>parseInt(p,16)/255).map(v=>v<=.04045?v/12.92:((v+.055)/1.055)**2.4);return .2126*(values[0]??0)+.7152*(values[1]??0)+.0722*(values[2]??0);}
function contrast(a:string,b:string){const l1=luminance(a),l2=luminance(b);return (Math.max(l1,l2)+.05)/(Math.min(l1,l2)+.05);}

test('shows actual replication paths and preserves independent HTTP/replication settings with accessible controls',async({page})=>{
  const capture=process.env.CONSOLE_SCREENSHOTS;
  if(capture)await mkdir(capture,{recursive:true});
  await page.goto('/settings');
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  await page.goto('/benchmark?scenario=read');
  await expect(page.getByRole('button',{name:'Запустить сравнение'})).toBeEnabled();
  await openNetwork(page);
  await page.getByRole('combobox',{name:'Сетевой сценарий',exact:true}).selectOption('remote_db');
  await expect(page.getByRole('spinbutton',{name:'Клиент ↔ профили мс RTT',exact:true})).toHaveValue('4');
  await expect(page.getByRole('spinbutton',{name:'Профили ↔ БД мс RTT',exact:true})).toHaveValue('60');
  await selectBenchmarkMode(page,'replication');
  const actual=page.locator('.replication-direct-path');
  await expect(actual).toContainText('LocalOnly GET');
  await expect(actual).toContainText('не через Gateway');
  await expect(actual.locator('.cache-node-region')).toHaveCount(3);
  await expect(page.locator('.repl-inactive-http')).toContainText('Профили ↔ БД 60 мс');
  await expect(page.locator('.benchmark-net-grid')).toHaveCount(0);
  await page.getByRole('combobox',{name:'Сетевой сценарий репликации',exact:true}).selectOption('regional');
  const cache=actual.locator('.cache-node-button');
  await cache.click();
  const dialog=page.getByRole('dialog',{name:'OraCache Топология'});
  await expect(dialog.getByLabel('RTT репликации в region-b',{exact:true})).toHaveValue('40');
  await expect(dialog.getByLabel('RTT репликации в region-c',{exact:true})).toHaveValue('40');
  await dialog.getByLabel('RTT репликации в region-c',{exact:true}).fill('160');
  await page.keyboard.press('Escape');
  await expect(cache).toBeFocused();
  await expect(page.getByRole('combobox',{name:'Сетевой сценарий репликации',exact:true})).toHaveValue('custom');
  if(capture)await page.screenshot({path:join(capture,'replication-path-desktop.png')});
  await selectBenchmarkMode(page,'read');
  await openNetwork(page);
  await expect(page.getByRole('spinbutton',{name:'Клиент ↔ профили мс RTT',exact:true})).toHaveValue('4');
  await expect(page.getByRole('spinbutton',{name:'Профили ↔ БД мс RTT',exact:true})).toHaveValue('60');
  await selectBenchmarkMode(page,'replication');
  await page.getByRole('button',{name:'Сбросить RTT репликации'}).click();
  await expect(page.locator('.repl-inactive-http')).toContainText('60 мс');
  await cache.click();
  await expect(dialog.getByLabel('RTT репликации в region-b',{exact:true})).toHaveValue('0');
  await expect(dialog.getByLabel('RTT репликации в region-c',{exact:true})).toHaveValue('0');
  await page.keyboard.press('Escape');
  // Use last real archived replica observation, without starting another run.
  const history=await(await page.request.get('/api/v1/benchmark/runs/history')).json() as Run[];
  const recorded=history.find(r=>r.settings.scenario==='replication'&&r.write_observations?.length!==0&&r.state==='done');
  expect(recorded).toBeTruthy();
  await page.goto(`/benchmark?scenario=replication&archive=${recorded!.id}`);
  const journal=page.getByRole('dialog',{name:'Журнал прогонов'});
  await expect(journal.locator('.trace-index').first()).toBeVisible();
  await journal.locator('.trace-index[aria-pressed=true]').focus();
  await page.keyboard.press('Home');
  await expect(journal.getByRole('button',{name:'Просмотреть запись 1',exact:true})).toBeFocused();
  await page.keyboard.press('End');
  await expect(journal.getByRole('button',{name:`Просмотреть запись ${recorded!.settings.requests}`,exact:true})).toBeFocused();
  const bounds=await journal.locator('.trace-index').first().boundingBox();
  expect(bounds!.width).toBeGreaterThanOrEqual(24);
  await journal.getByRole('button',{name:'Закрыть журнал'}).click();
  const checkContrast=async()=>{
    const palette=await page.evaluate(()=>{const s=getComputedStyle(document.documentElement);return Object.fromEntries(['--faint','--accent-wash','--canvas','--control-line','--raised'].map(k=>[k,s.getPropertyValue(k).trim()]));});
    expect(contrast(palette['--faint']!,palette['--accent-wash']!)).toBeGreaterThanOrEqual(4.5);
    expect(contrast(palette['--control-line']!,palette['--canvas']!)).toBeGreaterThanOrEqual(3);
  };
  await checkContrast();
  await page.setViewportSize({width:320,height:844});
  await page.getByRole('button',{name:'Сменить тему'}).click();
  await checkContrast();
  expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(320);
  if(capture){await actual.scrollIntoViewIfNeeded();await page.screenshot({path:join(capture,'replication-path-mobile.png')});}
  await page.getByRole('button',{name:'Переключить на английский'}).click();
  await expect(actual).toContainText('not through Gateway');
});
