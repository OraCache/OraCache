import {expect,test} from '@playwright/test';
import {mkdir} from 'node:fs/promises';
import {join} from 'node:path';
import {pathToFileURL} from 'node:url';
import type { Run } from '../src/benchmark';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK!=='1'&&process.env.CONSOLE_TEST_REGIONAL_BENCHMARK!=='1','Dedicated real profile demo with prior measurements required');
test.use({viewport:{width:1440,height:1000},reducedMotion:'reduce'});
test('downloads a self-contained printable report retaining the exact real run',async({page,context},testInfo)=>{
  const regional=process.env.CONSOLE_TEST_REGIONAL_BENCHMARK==='1';
  const capture=process.env.CONSOLE_SCREENSHOTS??testInfo.outputPath('report');
  await mkdir(capture,{recursive:true});
  const history=await(await page.request.get('/api/v1/benchmark/runs/history')).json() as Run[];
  const recorded=history.find(r=>r.state==='done'&&(regional?r.settings.scenario==='replication':(r.settings.scenario??'read')==='read'));
  expect(recorded).toBeTruthy();
  const original=await(await page.request.get(`/api/v1/benchmark/runs/${recorded!.id}`)).text();
  const exact=JSON.parse(original) as Run;
  await page.goto('/settings');
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  const current=await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;
  const archive=regional||current.id!==recorded!.id;
  await page.goto(`/benchmark?scenario=${regional?'replication':'read'}${archive?'&archive='+recorded!.id:''}`);
  const scope=archive?page.getByRole('dialog',{name:'Журнал прогонов'}):page.locator('main');
  const button=scope.getByRole('button',{name:'Скачать HTML-отчёт',exact:true});
  await expect(button).toBeVisible();
  const pending=page.waitForEvent('download');
  await button.click();
  const download=await pending;
  const name=regional?'replication-report':'read-report';
  expect(download.suggestedFilename()).toContain(recorded!.id!.slice(0,8));
  const path=join(capture,name+'.html');
  await download.saveAs(path);
  const offline=await context.newPage();
  const external:string[]=[];
  offline.on('request',r=>{if(/^https?:/.test(r.url()))external.push(r.url());});
  await context.setOffline(true);
  await offline.goto(pathToFileURL(path).toString());
  await expect(offline.getByRole('heading',{name:regional?'Отчёт о межрегиональной доставке':'Отчёт о производительности кэша',level:1})).toBeVisible();
  expect(await offline.locator('#raw-record').textContent()).toBe(original);
  expect(JSON.parse((await offline.locator('#raw-record').textContent())!)).toEqual(exact);
  expect(await offline.locator('script').count()).toBe(0);
  expect(external).toEqual([]);
  if(regional){
    await expect(offline.getByText('Доставка после ACK · p95',{exact:true})).toBeVisible();
    await offline.getByText('Подтверждения отдельных записей',{exact:true}).click();
    await expect(offline.getByText(exact.write_observations![0]!.ack_revision!,{exact:true}).first()).toBeVisible();
    await offline.getByText('Подтверждения отдельных записей',{exact:true}).click();
  }else{
    await expect(offline.getByText('Сравнение замеров',{exact:true})).toBeVisible();
    await expect(offline.getByText('PG общее исполнение SQL (мс)',{exact:true})).toBeVisible();
  }
  await offline.screenshot({path:join(capture,name+'.png')});
  await offline.pdf({path:join(capture,name+'.pdf'),format:'A4',printBackground:true,preferCSSPageSize:true});
  await offline.setViewportSize({width:390,height:844});
  expect(await offline.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(390);
  await offline.screenshot({path:join(capture,name+'-mobile.png')});
  await offline.close();
  await context.setOffline(false);
});
