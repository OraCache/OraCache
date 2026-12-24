import {expect,test} from '@playwright/test';
import {mkdir,readFile} from 'node:fs/promises';
import {join} from 'node:path';
import {pathToFileURL} from 'node:url';
import type {Run} from '../src/benchmark';
import {downloadRawRecord} from './download-record';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK!=='1'&&process.env.CONSOLE_TEST_REGIONAL_BENCHMARK!=='1','Dedicated real demo with retained journal records');
test.use({viewport:{width:1480,height:940},reducedMotion:'reduce'});

test('every retained record is independently available as exact JSON and offline HTML',async({page,browser},info)=>{
  const history=await(await page.request.get('/api/v1/benchmark/runs/history')).json() as Run[];
  expect(history.length).toBeGreaterThan(0);
  expect(history.length).toBeLessThanOrEqual(8);
  const capture=info.outputPath('archive');
  await mkdir(capture,{recursive:true});
  await page.addInitScript(()=>{localStorage.setItem('oracache-language','ru');localStorage.setItem('oracache-theme','dark');});
  const offline=await browser.newContext({offline:true,viewport:{width:390,height:844},reducedMotion:'reduce'});
  const report=await offline.newPage();
  const external:string[]=[];
  const errors:string[]=[];
  report.on('request',req=>{if(/^https?:/.test(req.url()))external.push(req.url());});
  page.on('pageerror',error=>errors.push(error.message));
  try{
    for(const entry of history){
      const id=entry.id!;
      expect(id).toMatch(/^[a-f0-9]{32}$/);
      const response=await page.request.get(`/api/v1/benchmark/runs/${id}`);
      expect(response.ok()).toBe(true);
      const original=await response.text();
      const scenario=entry.settings.scenario==='replication'||entry.settings.scenario==='stress'?entry.settings.scenario:'read';
      await page.goto(`/benchmark?scenario=${scenario}&archive=${id}`);
      const journal=page.getByRole('dialog',{name:'Журнал прогонов'});
      await expect(journal).toBeVisible();
      await expect(journal.locator('.history-item[aria-pressed=true]')).toContainText('#'+id.slice(0,8));
      const pending=page.waitForEvent('download');
      await journal.getByRole('button',{name:'Скачать HTML-отчёт',exact:true}).click();
      const download=await pending;
      expect(download.suggestedFilename()).toContain(id.slice(0,8));
      const htmlPath=join(capture,id+'.html');
      await download.saveAs(htmlPath);
      if(scenario==='read')await journal.getByText('Результаты измерений',{exact:true}).click();
      expect(await downloadRawRecord(page,journal)).toBe(original);
      await report.goto(pathToFileURL(htmlPath).href);
      await expect(report.getByRole('heading',{level:1})).toBeVisible();
      expect(await report.locator('#raw-record').textContent()).toBe(original);
      expect(await report.locator('script').count()).toBe(0);
      expect(await report.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(390);
      expect((await readFile(htmlPath,'utf8')).length).toBeGreaterThan(original.length);
      await page.keyboard.press('Escape');
      await expect(journal).not.toBeVisible();
      await expect(page.getByRole('button',{name:/Журнал прогонов/})).toBeFocused();
    }
    expect(external).toEqual([]);
    expect(errors).toEqual([]);
  }finally{await offline.close();}
});

test('loopback benchmark rejects invalid foreign and out-of-scope requests without mutating retained evidence',async({request})=>{
  const origin=new URL(process.env.CONSOLE_TEST_URL??'http://127.0.0.1:4080').origin;
  const base='/api/v1/benchmark';
  const before=await(await request.get(`${base}/runs/current`)).text();
  const history=await(await request.get(`${base}/runs/history`)).text();
  expect(JSON.parse(before).state).not.toBe('running');
  expect((await request.get('/api/v1/config',{headers:{Host:'not-local.invalid'}})).status()).toBe(403);
  expect((await request.get('/api/v1/config',{headers:{Origin:'https://not-local.invalid'}})).status()).toBe(403);
  const invalid='{';
  expect((await request.post(`${base}/runs`,{headers:{'Content-Type':'application/json'},data:invalid})).status()).toBe(403);
  expect((await request.post(`${base}/runs`,{headers:{Origin:'https://not-local.invalid','Content-Type':'application/json'},data:invalid})).status()).toBe(403);
  expect((await request.post(`${base}/runs`,{headers:{Origin:origin,'Content-Type':'text/plain'},data:invalid})).status()).toBe(415);
  expect((await request.post(`${base}/runs`,{headers:{Origin:origin,'Content-Type':'application/json'},data:invalid})).status()).toBe(400);
  expect((await request.post(`${base}/runs`,{headers:{Origin:origin},data:{requests:1}})).status()).toBe(400);
  expect((await request.post(`${base}/profiles/2`,{headers:{Origin:origin},data:{}})).status()).toBe(400);
  const index=await request.get('/benchmark');
  expect(index.headers()['x-frame-options']).toBe('DENY');
  expect(index.headers()['content-security-policy']).toContain("frame-ancestors 'none'");
  const current=await request.get(`${base}/runs/current`);
  expect(current.headers()['cache-control']).toBe('no-store');
  expect(await current.text()).toBe(before);
  expect(await(await request.get(`${base}/runs/history`)).text()).toBe(history);
});
