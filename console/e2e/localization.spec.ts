import { expect, test } from '@playwright/test';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK !== '1', 'Run on dedicated profile benchmark stack');

test('switches and persists Russian across every console route', async ({page}) => {
  const errors: string[] = [];
  page.on('pageerror', err => errors.push(err.message));
  const capture = process.env.CONSOLE_SCREENSHOTS;
  if (capture) await mkdir(capture, {recursive:true});
  await page.setViewportSize({width:1280,height:840});
  await page.goto('/settings');
  await expect(page.getByRole('heading',{name:'Settings',exact:true})).toBeVisible();
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  await expect(page.locator('html')).toHaveAttribute('lang','ru');
  await page.reload();
  await expect(page.getByRole('heading',{name:'Настройки',exact:true})).toBeVisible();
  await expect(page.getByRole('button',{name:'Русский',exact:true})).toHaveAttribute('aria-pressed','true');
  expect(await page.evaluate(()=>localStorage.getItem('oracache-language'))).toBe('ru');
  const routes = [
    ['/overview','Обзор кластера'], ['/topology','Топология кластера'], ['/regions','Регионы'], ['/nodes','Узлы хранения'],
    ['/shards','Raft-группы'], ['/replication','Межрегиональная репликация'], ['/containers','Инфраструктура'],
    ['/services','Сервисы и компоненты'], ['/operations','Операции и события'], ['/data','Данные кэша'],
    ['/benchmark','Демонстрация OraCache'], ['/grpc','Обозреватель gRPC API'], ['/api-docs','Документация API'],
    ['/grafana','Grafana'], ['/logs','Журналы контейнеров'], ['/profiles','Профили подключения'], ['/settings','Настройки'],
  ] as const;
  for(const [url,heading] of routes){
    await page.goto(url);
    await expect(page.getByRole('heading',{name:heading,level:1,exact:true})).toBeVisible();
    await expect(page.locator('html')).toHaveAttribute('lang','ru');
    expect(await page.locator('body').evaluate(el=>el.scrollWidth),url).toBeLessThanOrEqual(1280);
    if(capture && url==='/overview') await page.screenshot({path:join(capture,'overview-ru.png'),fullPage:true});
    if(capture && url==='/topology') await page.screenshot({path:join(capture,'topology-ru.png'),fullPage:true});
  }
  await page.getByRole('button',{name:'Переключить на английский',exact:true}).click();
  await expect(page.locator('html')).toHaveAttribute('lang','en');
  await expect(page.getByRole('heading',{name:'Settings',exact:true})).toBeVisible();
  await page.reload();
  await expect(page.getByRole('heading',{name:'Settings',exact:true})).toBeVisible();
  expect(errors).toEqual([]);
});
