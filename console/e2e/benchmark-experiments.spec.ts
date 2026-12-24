import {expect,test} from '@playwright/test';
import {mkdir,readFile,writeFile} from 'node:fs/promises';
import {join} from 'node:path';
import type {Run} from '../src/benchmark';
import {sameRequestPlan,recordedTopologyKey} from '../src/benchmark-repeatability';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK!=='1','Default dedicated demo');
test.use({viewport:{width:1480,height:940},video:{mode:'on',size:{width:1480,height:940}},reducedMotion:'no-preference'});
test('prepares the local and DB-only drafts, measures identical traces and charts actual archived A/B',async({page})=>{
  const capture=process.env.CONSOLE_SCREENSHOTS;
  if(capture)await mkdir(capture,{recursive:true});
  await page.goto('/settings');
  await page.getByRole('button',{name:'Русский',exact:true}).click();
  await page.goto('/benchmark?scenario=read');
  const current=async()=>await(await page.request.get('/api/v1/benchmark/runs/current')).json() as Run;
  const before=await current();
  await page.locator('.cockpit-presets > summary').click();
  const presets=page.getByRole('group',{name:'Подготовить эксперимент'});
  const network=page.locator('.benchmark-network');
  await expect(presets.getByRole('button',{name:/Индексный поиск/})).toBeEnabled();
  await page.getByLabel('Сетевой сценарий').selectOption('custom');
  await network.getByLabel(/Профили ↔ БД/).fill('37');
  await presets.getByRole('button',{name:/Индексный поиск/}).click();
  await expect(page.getByLabel('Сценарий нагрузки')).toHaveValue('basic');
  await expect(page.getByLabel('Сетевой сценарий')).toHaveValue('local');
  expect((await current()).id).toBe(before.id);
  const runs:Run[]=[];
  for(const [name,rtt,networkPreset] of [['Локальный замер',0,'local'],['Только БД +60 мс',60,'db_only']] as const){
    const button=presets.getByRole('button',{name:new RegExp(name.replace('+','\\+'))});
    await button.click();
    await expect(button).toHaveAttribute('aria-pressed','true');
    await expect(page.getByLabel('Сценарий нагрузки')).toHaveValue('overview');
    await expect(page.getByLabel('Доступ к ключам')).toHaveValue('hot');
    await expect(page.getByLabel('Запросов за этап')).toHaveValue('300');
    await expect(page.getByLabel('Параллельные запросы')).toHaveValue('8');
    await expect(page.getByLabel('Целевой RPS')).toHaveValue('100');
    await expect(page.getByLabel('Seed последовательности')).toHaveValue('42');
    await expect(page.getByLabel('Сетевой сценарий')).toHaveValue(networkPreset);
    await expect(network.getByLabel(/Клиент ↔ профили/)).toHaveValue('0');
    await expect(network.getByLabel(/Профили ↔ кэш/)).toHaveValue('0');
    await expect(network.getByLabel(/Профили ↔ БД/)).toHaveValue(String(rtt));
    expect((await current()).id).toBe(runs.at(-1)?.id??before.id);
    if(capture)await page.screenshot({path:join(capture,'experiment-draft-'+rtt+'.png')});
    const pending=page.waitForResponse(r=>r.request().method()==='POST'&&r.url().endsWith('/api/v1/benchmark/runs'));
    await page.getByRole('button',{name:'Сравнить режимы',exact:true}).click();
    const response=await pending;
    expect(response.status()).toBe(202);
    const started=await response.json() as Run;
    await expect(button).toBeDisabled();
    await expect.poll(async()=>{const r=await current();return r.id===started.id&&r.state!=='running';},{timeout:35000}).toBe(true);
    const run=await current();
    expect(run.state,run.error).toBe('done');
    expect(run.topology_status).toBe('matched');
    expect(run.settings.network?.db_rtt_ms).toBe(rtt);
    expect(run.results?.every(r=>r.success===300&&r.errors===0&&r.pg_selects===r.db_selects)).toBe(true);
    runs.push(run);
    await expect(button).toBeEnabled();
  }
  const [b,a]=runs as [Run,Run];
  expect(sameRequestPlan(a,b)).toBe(true);
  expect(a.workload_plan?.trace_sha256).toBe(b.workload_plan?.trace_sha256);
  expect(recordedTopologyKey(a.topology)).toBe(recordedTopologyKey(b.topology));
  expect(a.settings.network).toEqual({...b.settings.network,db_rtt_ms:60});
  await page.goto('/benchmark?scenario=read&archive='+a.id);
  const journal=page.getByRole('dialog',{name:'Журнал прогонов'});
  await journal.getByLabel('Сравнить A с другим прогоном (B)').selectOption(b.id!);
  const chart=journal.locator('.comparison-chart');
  await expect(journal.locator('.comparison-conditions')).toContainText('A 60 · B 0 мс RTT');
  await expect(journal.locator('.comparison-conditions')).toContainText('Снимки топологии обоих прогонов совпадают');
  const metricValues=async(name:string,key:'p95_ms'|'rps'|'pg_selects')=>{
    await chart.getByRole('button',{name,exact:true}).click();
    for(let i=0;i<3;i++){
      const row=chart.locator('[data-row="'+i+'"]');
      await expect(row.locator('[data-series="a"] b')).toHaveAttribute('data-value',String(a.results![i]![key]));
      await expect(row.locator('[data-series="b"] b')).toHaveAttribute('data-value',String(b.results![i]![key]));
    }
  };
  await metricValues('HTTP RPS','rps');await metricValues('SQL SELECT','pg_selects');await metricValues('Задержка','p95_ms');
  await chart.scrollIntoViewIfNeeded();
  if(capture)await page.screenshot({path:join(capture,'experiment-ab.png')});
  const html=page.waitForEvent('download');
  await journal.getByRole('button',{name:'Скачать отчёт A/B',exact:true}).click();
  const htmlText=await readFile((await(await html).path())!,'utf8');
  expect(htmlText).toContain('Совпадает подтверждённый план нагрузки');
  const raw=page.waitForEvent('download');
  await journal.getByRole('button',{name:'Скачать A/B JSON',exact:true}).click();
  const rawText=await readFile((await(await raw).path())!,'utf8');
  expect(rawText).toContain(a.id!);expect(rawText).toContain(b.id!);
  if(capture){
    await writeFile(join(capture,'experiment-ab.html'),htmlText);
    await writeFile(join(capture,'experiment-ab.json'),rawText);
    await writeFile(join(capture,'experiment-runs.json'),JSON.stringify(runs,null,2));
  }
  await page.setViewportSize({width:320,height:780});
  await chart.scrollIntoViewIfNeeded();
  expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(320);
  if(capture)await page.screenshot({path:join(capture,'experiment-ab-mobile.png')});
});
