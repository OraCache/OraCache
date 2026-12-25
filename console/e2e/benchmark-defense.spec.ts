import {test, expect, type Page, type TestInfo} from '@playwright/test';
import type {Run} from '../src/benchmark';
import {writeFile,mkdir,mkdtemp} from 'node:fs/promises';
import {fileURLToPath} from 'node:url';
import {join} from 'node:path';

const enabled=process.env.CONSOLE_MANAGED_DEFENSE==='1';
const capture=process.env.CONSOLE_DEFENSE_OUTPUT;
// A real walkthrough appends up to four runs to an eight-record ring. Save
// each existing full record, not the summary list, before the first POST.
async function preserveJournal(page:Page,info:TestInfo) {
  const list=async()=>{
    const response=await page.request.get('/api/v1/benchmark/runs/history');
    expect(response.ok()).toBe(true);
    const records=await response.json() as {id:string}[];
    const ids=records.map(record=>record.id);
    expect(new Set(ids).size).toBe(ids.length);
    for(const id of ids)expect(id).toMatch(/^[a-f0-9]{32}$/);
    return ids;
  };
  const ids=await list(); if(!ids.length)return;
  const parent=fileURLToPath(new URL('../../.console-state/profile-stand-manager/exports/',import.meta.url));
  await mkdir(parent,{recursive:true,mode:0o700});
  const folder=await mkdtemp(join(parent,'before-defense-'));
  for(const id of ids){
    const response=await page.request.get('/api/v1/benchmark/runs/'+id);
    expect(response.ok()).toBe(true);
    const raw=await response.body(),record=JSON.parse(raw.toString('utf8')) as Run;
    expect(record.id).toBe(id); expect(['done','cancelled','error']).toContain(record.state);
    await writeFile(join(folder,id+'.json'),raw,{mode:0o600,flag:'wx'});
  }
  expect(await list()).toEqual(ids);
  await writeFile(join(folder,'index.json'),JSON.stringify({ids},null,2),{mode:0o600,flag:'wx'});
  info.annotations.push({type:'preserved-journal',description:`${ids.length} complete records: ${folder}`});
}
async function shot(page:Page,name:string) {
  if(!capture) return;
  await mkdir(capture,{recursive:true});
  await page.screenshot({path:join(capture,name+'.png'),animations:'disabled'});
}
async function start(page:Page,button:string,testInfo:TestInfo) {
  const started=page.waitForResponse(r=>r.request().method()==='POST'&&r.url().endsWith('/api/v1/benchmark/runs'));
  await page.getByRole('button',{name:button,exact:true}).click();
  const response=await started;
  expect(response.ok()).toBe(true);
  const created:Run=await response.json();
  expect(created.id).toBeTruthy();
  let end:Run|undefined;
  await expect.poll(async()=>{
    const r=await page.request.get('/api/v1/benchmark/runs/current');
    if(!r.ok())return 'unavailable';
    const value:Run=await r.json();if(value.id!==created.id)return 'other';
    end=value;return value.state;
  },{timeout:60000,intervals:[300,500,700]}).toBe('done');
  const data=end!;
  expect(data.error).toBeFalsy();
  if(capture&&data.id) {
    await mkdir(capture,{recursive:true});
    await writeFile(join(capture,(data.settings.scenario??'read')+'-'+data.id.slice(0,8)+'.json'),JSON.stringify(data,null,2));
  }
  await testInfo.attach(data.settings.scenario??'read',{contentType:'application/json',body:Buffer.from(JSON.stringify({id:data.id,settings:data.settings,topology_status:data.topology_status,results:data.results?.map(v=>({phase:v.mode,success:v.success,requests:v.requests,errors:v.errors,p95:v.p95_ms,sql:v.pg_selects}))}))});
  return data;
}

test('defense walkthrough: compare a profile, configure nodes, stress the cache and verify regional delivery',async({page,baseURL},info)=>{
  test.skip(!enabled,'Opt in: creates measured runs in the local, managed demo only.');
  expect(baseURL).toMatch(/^http:\/\/(127\.0\.0\.1|localhost):4090\/?$/);
  test.setTimeout(180000);
  const status=await (await page.request.get('/api/v1/demo-stand/status')).json();
  expect(status.state).toBe('running');expect(status.busy).toBe(false);expect(status.run_active).toBe(false);
  await preserveJournal(page,info);
  await page.addInitScript(()=>{localStorage.setItem('oracache-language','ru');localStorage.setItem('oracache-theme','dark')});
  await page.goto('/benchmark');
  const mode=page.getByRole('combobox',{name:'Что тестируем',exact:true});
  await expect(mode).toBeEnabled();
  await mode.selectOption('read');
  const preset=page.locator('.demo-preset select');
  await preset.selectOption('database_wan');
  await expect(page.getByLabel('Задержка БД',{exact:true})).toHaveValue('60');
  await page.getByRole('button',{name:'Настройка OraCache',exact:true}).click();
  await expect(page.locator('.stand-manager fieldset:visible').first()).toContainText('Регионы');
  await page.getByRole('button',{name:'Настройка PostgreSQL',exact:true}).click();
  await expect(page.getByLabel('Количество профилей')).toHaveValue(String(status.actual.profile_count));
  await expect(page.getByRole('combobox',{name:'shared_buffers',exact:true})).toHaveValue(String(status.actual.shared_buffers_mb));
  await page.getByRole('button',{name:'Настройка PostgreSQL',exact:true}).click();
  await expect(page.locator('.stand-manager')).toBeHidden();
  const read=await start(page,'Запустить сравнение',info);
  expect(read.results?.map(r=>r.mode)).toEqual(['direct','cold','warm']);
  expect(read.results?.every(r=>r.success>0&&r.errors===0&&r.db_selects===r.pg_selects)).toBe(true);
  await expect(page.locator('.phase-row').first()).toBeVisible();
  await expect(page.locator('.pulse-dial')).toHaveCount(6);
  await expect(page.locator('.pulse-chart')).toHaveCount(2);
  await page.getByRole('button',{name:'Холодный кэш',exact:true}).click();
  await expect(page.locator('.pulse-charts [data-series="warm"]')).toHaveCount(0);
  await expect(page.locator('.pulse-charts [data-series="cold"]').first()).toBeVisible();
  await page.getByRole('button',{name:'Все этапы',exact:true}).click();
  await page.evaluate(()=>window.scrollTo(0,0));await shot(page,'comparison-desktop');
  await page.locator('.phase-evidence').scrollIntoViewIfNeeded();await shot(page,'comparison-results');
  await preset.selectOption('mixed');
  await expect(page.locator('.pulse-provenance')).toContainText('Предыдущий замер');
  const mixed=await start(page,'Запустить сравнение',info);
  expect(mixed.results?.length).toBe(3);
  for(const row of mixed.results??[]){
    expect(row.pulse?.read.success).toBeGreaterThan(0);expect(row.pulse?.write.success).toBeGreaterThan(0);
    expect(row.pulse?.pg_updates).toBe(row.pulse?.write.success);expect(row.pulse?.ops.select).toBe(row.pg_selects);
  }
  await expect(page.locator('.pulse-chart')).toHaveCount(3);
  await mode.selectOption('stress');
  await page.getByRole('button',{name:'Короткая проверка',exact:true}).click();
  const stress=await start(page,'Запустить стресс-тест',info);
  expect(stress.stress?.read.success).toBeGreaterThan(0);
  expect(stress.stress?.write.success).toBeGreaterThan(0);
  expect(stress.results?.length??0).toBe(0);
  await page.evaluate(()=>window.scrollTo(0,0));await shot(page,'stress-desktop');
  if(status.actual.regions>=2){
    await mode.selectOption('replication');
    await page.getByLabel('Последовательных записей').fill('3');
    const replication=await start(page,'Проверить репликацию',info);
    expect(replication.write_ack?.success).toBe(3);
    expect(replication.replication_results).toHaveLength(status.actual.regions-1);
    expect(replication.replication_results?.every(r=>r.delivered===3)).toBe(true);
    await page.evaluate(()=>window.scrollTo(0,0));await shot(page,'replication-desktop');
  }else expect(await mode.locator('option[value="replication"]').isDisabled()).toBe(true);
  await mode.selectOption('read');await page.setViewportSize({width:390,height:844});
  expect(await page.evaluate(()=>document.body.scrollWidth)).toBeLessThanOrEqual(390);
  await page.locator('.phase-evidence').scrollIntoViewIfNeeded();await shot(page,'comparison-mobile');
});
