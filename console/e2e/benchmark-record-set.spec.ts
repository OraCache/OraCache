import {downloadRawRecord} from './download-record';
import {expect,test} from '@playwright/test';
import {mkdir,readFile} from 'node:fs/promises';
import {join} from 'node:path';
import {pathToFileURL} from 'node:url';
import type {Run} from '../src/benchmark';
import {repetitionCohort} from '../src/benchmark-repeatability';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK!=='1'&&process.env.CONSOLE_TEST_REGIONAL_BENCHMARK!=='1','Dedicated real demos with saved runs');
test.use({viewport:{width:1480,height:1000},reducedMotion:'reduce'});
test('exports complete A/B and repeatability records, preserves raw JSON, refuses an evicted member',async({page,context},testInfo)=>{
  const regional=process.env.CONSOLE_TEST_REGIONAL_BENCHMARK==='1',port=regional?'4089':'4088';
  const capture=process.env.CONSOLE_SCREENSHOTS??testInfo.outputPath('record-sets');
  await mkdir(capture,{recursive:true});
  const scenario=regional?'replication':'read';
  const history=await(await page.request.get('/api/v1/benchmark/runs/history')).json() as Run[];
  const source=history.find(r=>(r.settings.scenario??'read')===scenario&&repetitionCohort(r,history).length>=2);
  expect(source?.id).toBeTruthy();
  const cohort=repetitionCohort(source!,history);
  const a=cohort[0]!,b=cohort[1]!;
  const originals=new Map<string,string>();
  for(const record of cohort){
    const response=await page.request.get(`/api/v1/benchmark/runs/${record.id}`);
    expect(response.ok()).toBe(true);
    originals.set(record.id!,await response.text());
  }
  await page.goto('/settings');
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  await page.goto(`/benchmark?scenario=${scenario}&archive=${a.id}`);
  const dialog=page.getByRole('dialog',{name:'Журнал прогонов'});
  await expect(dialog).toBeVisible();
  await dialog.getByLabel('Сравнить A с другим прогоном (B)').selectOption(b.id!);
  const comparison=dialog.locator('.archive-comparison'),repeat=dialog.locator('.repeatability-panel');
  await expect(comparison).toBeVisible();
  await expect(repeat).toContainText(`${cohort.length} прогонов с одинаковыми условиями`);
  if(!regional)await dialog.getByText('Результаты измерений',{exact:true}).click();
  expect(await downloadRawRecord(page,dialog)).toBe(originals.get(a.id!));

  // Simulate eviction only at the browser boundary. No record is removed from
  // the actual generator journal. The export must not emit a partial A/B file.
  const path='**/api/v1/benchmark/runs/'+b.id;
  await page.route(path,route=>route.fulfill({status:404,json:{error:'Synthetic browser-only eviction'}}));
  let downloads=0;
  page.on('download',()=>{downloads++;});
  await comparison.getByRole('button',{name:'Скачать отчёт A/B',exact:true}).click();
  await expect(comparison.getByRole('alert')).toContainText('#'+b.id!.slice(0,8));
  await expect(comparison.getByRole('alert')).toContainText('больше не хранится');
  expect(downloads).toBe(0);
  await page.unroute(path);

  const getFile=async(label:string,scope:typeof comparison,filename:string)=>{
    const pending=page.waitForEvent('download',{timeout:15000});
    await scope.getByRole('button',{name:label,exact:true}).click();
    const file=await pending,target=join(capture,filename);
    await file.saveAs(target);
    return target;
  };
  const ab=await getFile('Скачать отчёт A/B',comparison,`comparison-${port}.html`);
  const abJSON=await getFile('Скачать A/B JSON',comparison,`comparison-${port}.json`);
  const repeated=await getFile('Скачать отчёт повторяемости',repeat,`repeatability-${port}.html`);
  const repeatedJSON=await getFile('Скачать JSON группы',repeat,`repeatability-${port}.json`);
  for(const [path,kind,ids] of [[abJSON,'comparison',[a.id!,b.id!]],[repeatedJSON,'repeatability',cohort.map(r=>r.id!)] ] as const){
    const data=JSON.parse(await readFile(path,'utf8'));
    expect(data.schema).toBe('oracache-record-set-v1');expect(data.kind).toBe(kind);
    expect(data.records).toEqual(ids.map(id=>JSON.parse(originals.get(id)!)));
  }
  const offline=await context.newPage();
  const external:string[]=[];
  offline.on('request',request=>{if(/^https?:/.test(request.url()))external.push(request.url());});
  await context.setOffline(true);
  for(const [path,reportName,ids,kind] of [[ab,'Сравнение сохранённых замеров A/B',[a.id!,b.id!],'comparison'],
    [repeated,'Отчёт о повторяемости',cohort.map(r=>r.id!),'repeatability']] as const){
    await offline.setViewportSize({width:1480,height:1000});
    await offline.goto(pathToFileURL(path).toString());
    await expect(offline.getByRole('heading',{name:reportName,level:1})).toBeVisible();
    await expect(offline.locator('pre[data-record-id]')).toHaveCount(ids.length);
    for(const id of ids)expect(await offline.locator(`pre[data-record-id="${id}"]`).textContent()).toBe(originals.get(id));
    expect(await offline.locator('script').count()).toBe(0);
    if(kind==='comparison')await expect(offline.getByText('Δ A/B',{exact:true})).toBeVisible();
    else await expect(offline.getByText(/не объединённый p95/)).toBeVisible();
    await offline.screenshot({path:join(capture,`${kind}-${port}.png`)});
    await offline.pdf({path:join(capture,`${kind}-${port}.pdf`),format:'A4',printBackground:true,preferCSSPageSize:true});
    await offline.setViewportSize({width:390,height:844});
    expect(await offline.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(390);
    await offline.screenshot({path:join(capture,`${kind}-mobile-${port}.png`)});
  }
  expect(external).toEqual([]);
  await offline.close();
  await context.setOffline(false);
});
