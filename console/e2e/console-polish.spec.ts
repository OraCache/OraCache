import {selectBenchmarkMode} from './benchmark-controls';
import { expect, test } from '@playwright/test';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';

test.skip(process.env.CONSOLE_TEST_REGIONAL_BENCHMARK !== '1', 'Run on dedicated regional topology stand');

const routes = [
  ['/overview','Обзор кластера'], ['/topology','Топология кластера'], ['/regions','Регионы'], ['/nodes','Узлы хранения'],
  ['/shards','Raft-группы'], ['/replication','Межрегиональная репликация'], ['/containers','Инфраструктура'],
  ['/services','Сервисы и компоненты'], ['/operations','Операции и события'], ['/data','Данные кэша'],
  ['/benchmark','Демонстрация OraCache'], ['/grpc','Обозреватель gRPC API'], ['/api-docs','Документация API'],
  ['/grafana','Grafana'], ['/logs','Журналы контейнеров'], ['/profiles','Профили подключения'], ['/settings','Настройки'],
] as const;

test('all console routes preserve reflow, language, and accessible navigation', async ({page}) => {
  const errors: string[] = [];
  page.on('pageerror',error=>errors.push(error.message));
  const capture = process.env.CONSOLE_SCREENSHOTS;
  if(capture) await mkdir(capture,{recursive:true});
  await page.addInitScript(()=>{ if(!localStorage.getItem('oracache-language'))localStorage.setItem('oracache-language','ru'); });
  await page.setViewportSize({width:390,height:844});
  await page.goto('/overview');
  await expect(page.getByRole('heading',{name:'Обзор кластера',level:1})).toBeVisible();
  const open = page.getByRole('button',{name:'Открыть меню'});
  await open.focus();
  await open.press('Enter');
  const menu = page.getByRole('dialog',{name:'OraCache'});
  await expect(menu).toBeVisible();
  await expect(menu.getByRole('link',{name:'Тест кэша',exact:true})).toBeVisible();
  if(capture) await page.screenshot({path:join(capture,'mobile-navigation.png')});
  await page.keyboard.press('Escape');
  await expect(menu).not.toBeVisible();
  await expect(open).toBeFocused();
  await open.click();
  await menu.getByRole('link',{name:'Сервисы и компоненты',exact:true}).click();
  await expect(page).toHaveURL(/\/services$/);
  await expect(menu).not.toBeVisible();
  for(const [url,heading] of routes){
    await page.goto(url);
    await expect(page.getByRole('heading',{name:heading,level:1,exact:true})).toBeVisible();
    await expect(page.locator('html')).toHaveAttribute('lang','ru');
    expect(await page.locator('body').evaluate(el=>el.scrollWidth),url).toBeLessThanOrEqual(390);
    if(url==='/regions'){
      await expect(page.getByText('Прокрутите для остальных столбцов').first()).toBeVisible();
      const table = page.getByRole('region',{name:'Прокручиваемая таблица данных'}).first();
      await table.focus();
      expect(await table.evaluate(el=>el.scrollWidth>el.clientWidth)).toBe(true);
      await table.press('ArrowRight');
    }
    if(capture && ['/overview','/regions','/topology','/replication','/benchmark','/containers'].includes(url)) await page.screenshot({path:join(capture,`mobile${url.replace('/','-')}.png`),fullPage:true});
  }
  await page.setViewportSize({width:1480,height:1000});
  await page.goto('/topology');
  await expect(page.getByRole('button',{name:/Открыть регион region-c/})).toBeVisible();
  await page.getByRole('button',{name:/Открыть регион region-c/}).click();
  await expect(page.getByRole('heading',{name:/Узел: region-c/})).toBeVisible();
  await page.getByRole('button',{name:'Переключить на английский',exact:true}).click();
  await page.getByRole('button',{name:'Cycle theme'}).click();
  await expect(page.locator('html')).toHaveAttribute('data-theme','light');
  await expect(page.getByRole('heading',{name:'Cluster Topology',exact:true,level:1})).toBeVisible();
  if(capture) await page.screenshot({path:join(capture,'topology-en-light.png'),fullPage:true});
  await page.goto('/containers');
  await expect(page.getByText('Docker · Not configured')).toBeVisible();
  await page.getByRole('button',{name:'networks',exact:false}).click();
  await expect(page.getByText('Network inventory is not enabled.')).toBeVisible();
  await expect(page.locator('.problem')).toHaveCount(0);
  await page.goto('/benchmark?scenario=replication');
  await expect(page.getByRole('combobox',{name:'Test target'})).toHaveValue('replication');
  await expect(page.getByRole('heading',{name:'Run telemetry'})).toBeVisible();
  await expect(page.locator('.benchmark-cockpit[data-mode="replication"],.benchmark-cockpit-page[data-mode="replication"] .benchmark-cockpit')).toBeVisible();
  await expect(page.locator('.replication-direct-path')).toBeVisible();
  await selectBenchmarkMode(page,'read');
  await expect(page.getByRole('region',{name:'Pulse Flow'})).toBeVisible();
  await expect(page.locator('.replication-direct-path')).toHaveCount(0);
  await expect(page.locator('.benchmark-cockpit-page[data-mode="read"] .pulse-map')).toBeVisible();
  await expect(page).toHaveURL(/scenario=read/);
  expect(errors).toEqual([]);
});
