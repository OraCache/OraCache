import {openTechnicalReport} from './benchmark-controls';
import {expect,test} from '@playwright/test';
import {mkdir,readFile,writeFile} from 'node:fs/promises';
import {join} from 'node:path';
import type {Run} from '../src/benchmark';
import {verifiedFreshness,type FreshnessReport} from '../src/benchmark-freshness';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK!=='1'&&process.env.CONSOLE_TEST_REGIONAL_BENCHMARK!=='1','Dedicated synthetic profile demo only');
test.use({viewport:{width:1480,height:1000},video:{mode:'on',size:{width:1480,height:1000}},reducedMotion:'reduce'});
test('proves both cache-aside views after explicit conditional edit, then restores original city',async({page})=>{
  const regional=process.env.CONSOLE_TEST_REGIONAL_BENCHMARK==='1',port=regional?'4089':'4088';
  const capture=process.env.CONSOLE_SCREENSHOTS;
  if(capture)await mkdir(capture,{recursive:true});
  const base=await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;
  expect(base.state).not.toBe('running');
  const basicBefore=await(await page.request.get('/api/v1/benchmark/profiles/1?mode=direct&view=basic')).text();
  const overviewBefore=await(await page.request.get('/api/v1/benchmark/profiles/1?mode=direct&view=overview')).text();
  const original=JSON.parse(basicBefore).city as string;
  expect(typeof original).toBe('string');
  const changed=original==='OraCache Demo A'?'OraCache Demo B':'OraCache Demo A';
  let restored=false;
  try {
    await page.goto('/settings');
    await page.getByRole('button',{name:'Русский',exact:true}).click();
    await page.goto('/benchmark?scenario=read');
    const start=page.getByRole('button',{name:'Запустить сравнение'});
    await expect(start).toBeEnabled();
    await openTechnicalReport(page);
    await page.getByText('Проверка актуальности кэша',{exact:true}).click();
    const section=page.locator('.freshness-disclosure');
    const edit=section.getByRole('button',{name:'Изменить город и проверить'});
    await expect(edit).toBeDisabled();
    await section.getByRole('button',{name:'Прочитать город'}).click();
    await expect(section.locator('.freshness-current strong')).toHaveText(original);
    const input=section.getByLabel('Новый город профиля #1');
    await input.fill(original);
    await expect(edit).toBeDisabled();
    await input.fill(changed);
    await expect(edit).toBeEnabled();
    const responsePromise=page.waitForResponse(r=>r.request().method()==='POST'&&r.url().endsWith('/api/v1/benchmark/profile-freshness'));
    await edit.click();
    const response=await responsePromise;
    expect(response.status()).toBe(200);
    const report=await response.json() as FreshnessReport;
    expect(verifiedFreshness(report)).toBe(true);
    expect(report.previous_city).toBe(original);
    expect(report.requested_city).toBe(changed);
    expect(report.steps.length).toBe(12);
    expect(report.invalidations.map(i=>i.status)).toEqual(['deleted','deleted']);
    const proof=section.locator('.freshness-evidence');
    await expect(proof).toContainText('Обе обновлённые версии кэша совпадают');
    await expect(proof.locator('.freshness-step[data-observation=hit]')).toHaveCount(4);
    await expect(proof.locator('.freshness-step[data-observation=miss]')).toHaveCount(2);
    await expect(section.locator('.freshness-current strong')).toHaveText(changed);
    await proof.scrollIntoViewIfNeeded();
    if(capture){await page.screenshot({path:join(capture,`freshness-proof-${port}.png`)});await writeFile(join(capture,`freshness-proof-${port}.json`),JSON.stringify(report,null,2));}
    await proof.getByText('Точные свидетельства чтений и инвалидации',{exact:true}).click();
    await expect(proof.locator('tbody tr')).toHaveCount(12);
    if(capture)await page.screenshot({path:join(capture,`freshness-exact-${port}.png`)});
    const pendingDownload=page.waitForEvent('download');
    await proof.getByRole('button',{name:'Скачать JSON проверки'}).click();
    const downloaded=await pendingDownload;
    expect(JSON.parse(await readFile((await downloaded.path())!,'utf8'))).toEqual(report);
    await proof.getByText('Точные свидетельства чтений и инвалидации',{exact:true}).click();
    await page.setViewportSize({width:320,height:780});
    await page.getByRole('button',{name:'Сменить тему'}).click();
    await proof.scrollIntoViewIfNeeded();
    expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(320);
    if(capture)await page.screenshot({path:join(capture,`freshness-mobile-${port}.png`)});
    await page.setViewportSize({width:1480,height:1000});
    await section.getByRole('button',{name:/Подставить исходный город/}).click();
    await expect(input).toHaveValue(original);
    await expect(section.locator('.freshness-current strong')).toHaveText(changed);
    const restorePromise=page.waitForResponse(r=>r.request().method()==='POST'&&r.url().endsWith('/api/v1/benchmark/profile-freshness'));
    await edit.click();
    const restoreResponse=await restorePromise;
    expect(restoreResponse.status()).toBe(200);
    expect(verifiedFreshness(await restoreResponse.json() as FreshnessReport)).toBe(true);
    await expect(section.locator('.freshness-current strong')).toHaveText(original);
    restored=true;
    const after=await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;
    expect(after.id).toBe(base.id);
    expect(after.state).toBe(base.state);
    expect(await(await page.request.get('/api/v1/benchmark/profiles/1?mode=direct&view=basic')).text()).toBe(basicBefore);
    expect(await(await page.request.get('/api/v1/benchmark/profiles/1?mode=direct&view=overview')).text()).toBe(overviewBefore);
    for(const view of ['basic','overview']){
      const response=await page.request.get(`/api/v1/benchmark/profiles/1?mode=cache&view=${view}`);
      expect(response.headers()['x-profile-source']).toBe('hit');
      expect(response.headers()['x-db-queries']).toBe('0');
      expect(await response.text()).toBe(view==='basic'?basicBefore:overviewBefore);
    }
    const conflict=await page.request.post('/api/v1/benchmark/profile-freshness',{headers:{Origin:new URL(page.url()).origin},data:{city:changed,expected_city:'not-the-current-city'}});
    expect(conflict.status()).toBe(409);
    expect((await conflict.json() as FreshnessReport).mutation_state).toBe('not_applied');
    expect(await(await page.request.get('/api/v1/benchmark/profiles/1?mode=direct&view=basic')).text()).toBe(basicBefore);
  }finally{
    // Do not overwrite any other city. Emergency restoration is conditional
    // and only the known synthetic value written by this test can be reverted.
    if(!restored){
      const current=await(await page.request.get('/api/v1/benchmark/profiles/1?mode=direct&view=basic')).json();
      if(current.city===changed){
        const result=await page.request.post('/api/v1/benchmark/profiles/1',{headers:{Origin:new URL(page.url()).origin},data:{city:original,expected_city:changed}});
        expect(result.ok()).toBe(true);
      }
    }
  }
});
