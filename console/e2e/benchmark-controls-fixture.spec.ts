import {expect,test,type Page} from '@playwright/test';
import {fileURLToPath} from 'node:url';
import type {Run,Result,PhaseSeries} from '../src/benchmark';
import type {BenchmarkTopology} from '../src/benchmark-topology';
import {demoPresetSettings} from '../src/benchmark-demo-presets';
import {maximumDraft} from '../src/benchmark-duration';
import {openAdvanced,selectBenchmarkMode} from './benchmark-controls';
import type {PulseResult} from '../src/benchmark-pulse';

// Serve the already-built bundle entirely through Playwright's browser route.
// No server, worker or access to a running OraCache deployment is required.
const fixtureOrigin='http://oracache-ui-fixture.test';
async function staticBundle(page:Page) {
  await page.route('**/*',async route=>{
    const url=new URL(route.request().url());
    if(url.origin!==fixtureOrigin||url.pathname.startsWith('/api/'))return route.abort();
    const asset=/^\/(?:assets\/[A-Za-z0-9._-]+|logo\.svg|favicon\.ico)$/.test(url.pathname)?url.pathname:'/index.html';
    try {return await route.fulfill({path:fileURLToPath(new URL('../dist'+asset,import.meta.url))});}
    catch {return route.fulfill({status:404,body:'Fixture resource not found'});}
  });
}
const configFixture={benchmark_enabled:true,profile:'Local Docker',regions:[],grafana:'',version:'fixture',write_enabled:false,docker_writes:false,image:'',network:''};
const snapshotFixture=()=>({at:new Date().toISOString(),topology_at:new Date().toISOString(),control:'connecting',docker:'',monitoring:'',grafana:'',config:null,routes:null,metrics:null,containers:null,events:[]});
const topologyFixture:BenchmarkTopology={ready:true,revision:1,partition_count:1,regions:[{id:'region-a',role:'master',gateways:[{id:'gw-a',ready:true}],partitions:[{id:0,group_id:'group-a',leader:'node-a',replicas:[{id:'node-a',ready:true,role:'leader'}]}]}],replication_targets:[]};

// Browser-only fixture: every API call is intercepted. No Compose deployment,
// data changes, or actual benchmark requests. Real measurement specs are separate.
test('one compact mode selector, honest presets, locking and topology access',async({page})=>{
  const errors:string[]=[];
  page.on('pageerror',error=>errors.push(error.message));
  await page.addInitScript(()=>localStorage.setItem('oracache-language','ru'));
  await staticBundle(page);
  const topology=topologyFixture;
  let current:Run={state:'idle',phase:'idle',completed:0,total:0,settings:demoPresetSettings('local_overview',[]),results:[]};
  const posts:string[]=[];
  await page.route('**/api/v1/**',async route=>{
    const path=new URL(route.request().url()).pathname;
    switch(path){
      case '/api/v1/config':return route.fulfill({json:configFixture});
      case '/api/v1/snapshot':return route.fulfill({json:snapshotFixture()});
      case '/api/v1/benchmark/runs/current':return route.fulfill({json:current});
      case '/api/v1/benchmark/runs/history':return route.fulfill({json:[]});
      case '/api/v1/benchmark/topology':return route.fulfill({json:topology});
      case '/api/v1/benchmark/runs':{
        posts.push(path);
        current={...current,id:'ui-fixture-only',state:'running',phase:'direct',settings:route.request().postDataJSON() as Run['settings'],total:100};
        return route.fulfill({status:202,json:current});
      }
      case '/api/v1/demo-stand/status':return route.fulfill({status:404,json:{error:'No stand in the UI fixture'}});
      default:return route.fulfill({status:404,json:{error:'Fixture does not implement this route'}});
    }
  });
  await page.goto(fixtureOrigin+'/benchmark');
  const mode=page.getByRole('combobox',{name:'Что тестируем',exact:true});
  const preset=page.getByRole('combobox',{name:'Сценарий',exact:true});
  const read=page.getByRole('spinbutton',{name:'Чтение, запр./с'});
  const write=page.getByRole('spinbutton',{name:'Запись, запр./с'});
  const start=page.getByRole('button',{name:'Запустить сравнение',exact:true});
  await expect(start).toBeEnabled();
  await expect(mode).toHaveValue('read');
  await expect(mode.locator('option[value="replication"]')).toBeDisabled();
  await expect(page.locator('.pulse-map')).toBeVisible();
  await expect(page.locator('.benchmark-network')).not.toBeVisible();
  await expect(page.locator('.pulse-more')).not.toHaveAttribute('open','');
  await expect(page.locator('.cockpit-details-drawer')).not.toHaveAttribute('open','');
  await expect(preset).toHaveValue('local_overview');
  const durationField=page.locator('input[name="duration_sec"]');
  await expect(durationField).toHaveValue('15');
  await preset.selectOption('intense');
  await expect(durationField).toHaveValue('15');
  await page.getByRole('button',{name:'60 секунд',exact:true}).click();
  await expect(durationField).toHaveValue('60');
  await expect(preset).toHaveValue('');
  await preset.selectOption('database_wan');
  await expect(durationField).toHaveValue('15');
  await expect(preset).toHaveValue('database_wan');
  await expect(page.getByRole('spinbutton',{name:'Задержка БД'})).toHaveValue('60');
  await read.fill('101');
  await expect(preset).toHaveValue('');
  await preset.selectOption('mixed');
  await expect(read).toHaveValue('200');
  await expect(write).toHaveValue('20');
  await expect(page.getByRole('spinbutton',{name:'Задержка БД'})).toHaveValue('0');
  expect(posts).toHaveLength(0);
  await openAdvanced(page);
  await expect(page.locator('input[name="requests"]')).toHaveCount(0);
  const feedback=page.locator('#benchmark-launch-feedback');
  await expect(feedback).toBeEmpty();
  await read.fill('0');
  await write.fill('0');
  await expect(start).toBeDisabled();
  await expect(read).toHaveAttribute('aria-invalid','true');
  await expect(write).toHaveAttribute('aria-invalid','true');
  await expect(feedback).toContainText('больше нуля');
  await read.fill('10001');
  await expect(feedback).toContainText('предел нагрузчика, а не кэша');
  await read.fill('1');
  await durationField.fill('61');
  await expect(feedback).toContainText('длительность от 1 до 60');
  await durationField.fill('1');
  await expect(start).toBeEnabled();
  await durationField.fill('15');
  await read.fill('200');
  await expect(start).toBeEnabled();
  const seed=page.getByLabel('Номер последовательности запросов');
  await seed.fill('0');
  await expect(seed).toHaveAttribute('aria-invalid','true');
  await expect(feedback).toContainText('номер последовательности');
  await seed.fill('42');
  const rtt=page.getByRole('spinbutton',{name:'Задержка БД'});
  await rtt.fill('201');
  await expect(start).toBeDisabled();
  await expect(feedback).toContainText('задержки RTT');
  await rtt.fill('0');
  await expect(feedback).toBeEmpty();
  await expect(page.locator('select[name="auto_concurrency"]')).toHaveValue('auto');
  await expect(page.locator('input[name="concurrency"]')).toHaveCount(0);
  await page.getByLabel('Выбор профилей').selectOption('uniform');
  await expect(preset).toHaveValue('');
  await page.getByRole('button',{name:'Подробности сети'}).click();
  await expect(page.locator('.benchmark-network')).toBeVisible();
  await expect(page.locator('.benchmark-network').locator('..').locator(':scope > summary')).toBeFocused();
  await selectBenchmarkMode(page,'stress');
  const stressStart=page.getByRole('button',{name:'Запустить стресс-тест'});
  await expect(stressStart).toBeVisible();
  const duration=page.locator('input[name="stress_duration_sec"]');
  await duration.fill('31');
  await expect(stressStart).toBeDisabled();
  await expect(duration).toHaveAttribute('aria-invalid','true');
  await expect(feedback).toContainText('длительность от 1 до 30');
  await duration.fill('30');
  await page.locator('input[name="stress_read_rps"]').fill('20001');
  await expect(feedback).toContainText('предел нагрузчика');
  await expect(stressStart).toBeDisabled();
  await page.getByRole('button',{name:'Короткая проверка'}).click();
  await expect(stressStart).toBeEnabled();
  await expect(feedback).toBeEmpty();
  await page.getByRole('button',{name:'К настройкам стенда'}).click();
  await expect(mode).toHaveValue('read');
  await preset.selectOption('local_overview');
  await start.click();
  await expect(mode).toBeDisabled();
  await expect(preset).toBeDisabled();
  await expect(read).toBeDisabled();
  await expect(page.getByRole('button',{name:'Остановить прогон'})).toBeEnabled();
  expect(posts).toHaveLength(1);
  expect(current.settings.pulse).toEqual({auto_concurrency:true,write_rps:0,duration_sec:15});
  expect(current.settings.requests).toBe(300);
  current={...current,state:'done',phase:'done'};
  await expect(start).toBeEnabled();
  await page.getByRole('button',{name:'Максимум',exact:true}).click();
  await expect(read).toHaveCount(0);await expect(page.locator('input[name="saturate_read"]')).toBeChecked();
  await page.locator('input[name="saturate_read"]').uncheck();
  await expect(start).toBeDisabled();await expect(feedback).toContainText('Включите чтение или запись');
  await page.locator('input[name="saturate_write"]').check();
  await page.getByRole('button',{name:'30 секунд',exact:true}).click();
  await expect(durationField).toHaveValue('30');
  await start.click();await expect(start).toHaveCount(0);
  expect(posts).toHaveLength(2);expect(current.settings).toMatchObject({requests:0,rps:0,pulse:{duration_sec:30,write_rps:0,saturate_read:false,saturate_write:true}});
  current={...current,state:'done',phase:'done'};await expect(start).toBeEnabled();
  await page.setViewportSize({width:390,height:844});
  expect(await page.locator('body').evaluate(body=>body.scrollWidth)).toBeLessThanOrEqual(390);
  expect(errors).toEqual([]);
});


// Deliberately incomplete, browser-only measurements exercise the distinction
// between a measured zero and an absent sample; they are not benchmark claims.
function mixedPhaseFixture():Run {
  const phases=['direct','cold','warm'] as const;
  const results:Result[]=phases.map((mode,i)=>{
    const read95=[11,22,33][i]!,write95=[101,202,undefined][i];
    const selects=[80,22,0][i]!,updates=i===2?undefined:20;
    const pulse:PulseResult={
      read:{sent:80,success:80,errors:0,late:0,capacity:0,p50_ms:1,p95_ms:read95,p99_ms:read95+1},
      write:{sent:20,success:20,errors:0,late:0,capacity:0,p50_ms:write95===undefined?undefined:2,p95_ms:write95,p99_ms:write95===undefined?undefined:write95+1},
      ops:{select:selects,update:updates??0,get:i?80:0,fill:i===1?22:0,invalidate:i?20:0},
      missing:i===2?1:0,peak_in_flight:5,limit:256,verified_writes:20,pg_updates:updates,
    };
    return {mode,requests:100,success:100,errors:0,duration_ms:1000,rps:100,p50_ms:1,p95_ms:999,p99_ms:1000,db_selects:selects,pg_selects:selects,hits:i?80-selects:0,misses:i?selects:0,hit_rate:i?(80-selects)/80:0,pulse};
  });
  const series:PhaseSeries[]=results.map(r=>({mode:r.mode,interval_ms:1000,partial:false,windows:[{start_ms:0,end_ms:1000,completed:100,success:100,errors:0,rps:100,p50_ms:1,p95_ms:r.p95_ms,p99_ms:r.p99_ms,hits:r.hits,misses:r.misses,response_selects:r.pg_selects,pulse:r.pulse}]}));
  return {id:'phase-fixture-only',state:'done',phase:'done',completed:300,total:300,settings:{...demoPresetSettings('mixed',[]),requests:100,rps:80,pulse:{duration_sec:1,auto_concurrency:true,write_rps:20}},topology:topologyFixture,topology_status:'matched',results,series};
}

test('phase matrix isolates read and write samples and filters all charts by keyboard',async({page})=>{
  const errors:string[]=[];page.on('pageerror',error=>errors.push(error.message));
  await page.addInitScript(()=>localStorage.setItem('oracache-language','ru'));
  await staticBundle(page);
  const current=mixedPhaseFixture();
  await page.route('**/api/v1/**',async route=>{
    expect(route.request().method()).toBe('GET');
    switch(new URL(route.request().url()).pathname){
      case '/api/v1/config':return route.fulfill({json:configFixture});
      case '/api/v1/snapshot':return route.fulfill({json:snapshotFixture()});
      case '/api/v1/benchmark/runs/current':return route.fulfill({json:current});
      case '/api/v1/benchmark/runs/history':return route.fulfill({json:[]});
      case '/api/v1/benchmark/topology':return route.fulfill({json:topologyFixture});
      default:return route.fulfill({status:404,json:{error:'Fixture does not implement this route'}});
    }
  });
  await page.goto(fixtureOrigin+'/benchmark');
  const matrix=page.locator('.phase-evidence');
  const read=matrix.getByRole('button',{name:'Чтение',exact:true});
  const write=matrix.getByRole('button',{name:'Запись',exact:true});
  const all=matrix.getByRole('button',{name:'Все этапы',exact:true});
  const cold=matrix.locator('.phase-row.phase-cold button');
  const warm=matrix.locator('.phase-row.phase-warm button');
  const cells=(mode:string)=>matrix.locator('.phase-row.phase-'+mode+' td b');
  const charts=page.locator('.pulse-charts');
  await expect(matrix).toBeVisible();
  await expect(read).toHaveAttribute('aria-pressed','true');
  await expect(write).toHaveAttribute('aria-pressed','false');
  await expect(cells('direct')).toHaveText(['11 мс','80']);
  await expect(cells('cold')).toHaveText(['22 мс','22']);
  await expect(cells('warm')).toHaveText(['33 мс','0']);
  // HTTP aggregate p95=999 in the fixture; it must never replace per-op p95.
  await expect(matrix).not.toContainText('999');
  await expect(matrix.locator('.phase-change')).toHaveCount(0);
  await write.focus();await write.press('Space');
  await expect(write).toBeFocused();
  await expect(write).toHaveAttribute('aria-pressed','true');
  await expect(read).toHaveAttribute('aria-pressed','false');
  await expect(cells('direct')).toHaveText(['101 мс','20']);
  await expect(cells('cold')).toHaveText(['202 мс','20']);
  await expect(cells('warm')).toHaveText(['—','—']);
  await expect(all).toHaveAttribute('aria-pressed','true');
  await expect(charts.locator('[data-series]')).toHaveCount(12);
  await cold.focus();await cold.press('Enter');
  await expect(cold).toBeFocused();
  await expect(cold).toHaveAttribute('aria-pressed','true');
  await expect(all).toHaveAttribute('aria-pressed','false');
  await expect(charts.locator('[data-series]')).toHaveCount(4);
  await expect(charts.locator('[data-series="cold"]')).toHaveCount(4);
  await expect(charts.locator('[data-series="direct"], [data-series="warm"]')).toHaveCount(0);
  await warm.click();
  await expect(warm).toHaveAttribute('aria-pressed','true');
  await expect(cold).toHaveAttribute('aria-pressed','false');
  await expect(charts.locator('[data-series="warm"]')).toHaveCount(4);
  await read.focus();await read.press('Enter');
  await expect(cells('warm')).toHaveText(['33 мс','0']);
  await expect(warm).toHaveAttribute('aria-pressed','true');
  await all.focus();await all.press('Space');
  await expect(all).toBeFocused();
  await expect(all).toHaveAttribute('aria-pressed','true');
  await expect(warm).toHaveAttribute('aria-pressed','false');
  await expect(charts.locator('[data-series]')).toHaveCount(12);
  for(const phase of ['direct','cold','warm'])await expect(charts.locator('[data-series="'+phase+'"]')).toHaveCount(4);
  const readChart=charts.getByRole('img',{name:'Задержка чтения · p95',exact:true});
  const reading=readChart.locator('../..').getByRole('status');
  await readChart.focus();await readChart.press('Home');
  await expect(reading).toContainText('0–1 с');
  await expect(reading).toContainText('11 мс');
  await readChart.press('End');
  await expect(reading).toContainText('33 мс');
  await readChart.press('Escape');await expect(reading).toBeEmpty();
  await page.setViewportSize({width:390,height:844});
  const bounds=await readChart.boundingBox();
  expect(bounds).not.toBeNull();
  await readChart.click({position:{x:bounds!.width/2,y:bounds!.height*.05}});
  await expect(reading).toContainText('Прогретый кэш');
  await expect(reading).toContainText('33 мс');
  await expect(matrix).toBeVisible();
  await expect(charts).toBeVisible();
  expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(390);
  expect(await matrix.evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(await matrix.evaluate(el=>el.clientWidth));
  // The result also lives in the journal's narrow detail column. Responsive
  // labels must fit that column even though the page itself stays wide.
  await page.setViewportSize({width:1280,height:840});
  await page.addStyleTag({content:'.pulse-board{width:440px;max-width:100%}'});
  expect(await matrix.locator('th,td').evaluateAll(cells=>cells.filter(c=>c.scrollWidth>c.clientWidth+1).map(c=>c.textContent))).toEqual([]);
  expect(errors).toEqual([]);
});

test('archived phase matrix keeps full names and linked metrics at narrow actual widths',async({page})=>{
  const errors:string[]=[];page.on('pageerror',error=>errors.push(error.message));
  await page.addInitScript(()=>localStorage.setItem('oracache-language','ru'));
  await staticBundle(page);
  const archived={...mixedPhaseFixture(),id:'e'.repeat(32)};
  await page.route('**/api/v1/**',async route=>{
    expect(route.request().method()).toBe('GET');
    switch(new URL(route.request().url()).pathname){
      case '/api/v1/config':return route.fulfill({json:configFixture});
      case '/api/v1/snapshot':return route.fulfill({json:snapshotFixture()});
      case '/api/v1/benchmark/runs/current':return route.fulfill({json:archived});
      case '/api/v1/benchmark/runs/history':return route.fulfill({json:[archived]});
      case '/api/v1/benchmark/runs/history/status':return route.fulfill({json:{persistent:true,saved_runs:1}});
      case '/api/v1/benchmark/runs/'+archived.id:return route.fulfill({json:archived});
      case '/api/v1/benchmark/topology':return route.fulfill({json:topologyFixture});
      default:return route.fulfill({status:404,json:{error:'No external service in the UI fixture'}});
    }
  });
  await page.goto(fixtureOrigin+'/benchmark?archive='+archived.id);
  const journal=page.getByRole('dialog',{name:'Журнал прогонов'});
  const matrix=journal.locator('.phase-evidence');
  const table=matrix.getByRole('table');
  const warm=matrix.getByRole('button',{name:'Прогретый кэш',exact:true});
  const all=matrix.getByRole('button',{name:'Все этапы',exact:true});
  await expect(matrix).toBeVisible();
  await expect(table.getByRole('row')).toHaveCount(4);await expect(table.getByRole('columnheader')).toHaveCount(3);await expect(table.getByRole('rowheader')).toHaveCount(3);await expect(table.getByRole('cell')).toHaveCount(6);
  for(const width of [320,390,768,1280]){
    await page.setViewportSize({width,height:844});
    const geometry=await matrix.evaluate(el=>({width:el.clientWidth,scroll:el.scrollWidth}));
    expect(geometry.scroll).toBeLessThanOrEqual(geometry.width+1);
    const rows=matrix.locator('.phase-row');
    // A numeric duration and its unit belong on one visual line at every width.
    const sameLine=await rows.locator('td b:has(small)').evaluateAll(items=>items.map(item=>{
      const digits=document.createRange();digits.selectNodeContents(item.firstChild!);
      const number=digits.getBoundingClientRect(),unit=item.querySelector('small')!.getBoundingClientRect();
      return Math.min(number.bottom,unit.bottom)>Math.max(number.top,unit.top);
    }));
    expect(sameLine).toEqual([true,true,true]);
    const labels=await rows.locator('th button').evaluateAll(buttons=>buttons.map(button=>{
      const node=[...button.childNodes].find(n=>n.nodeType===Node.TEXT_NODE)!;const range=document.createRange();range.selectNodeContents(node);
      return {text:node.textContent,lineCount:range.getClientRects().length,overflow:button.scrollWidth>button.clientWidth+1};
    }));
    expect(labels.map(x=>x.text)).toEqual(['Напрямую','Холодный кэш','Прогретый кэш']);
    expect(labels.some(x=>x.overflow)).toBe(false);
    if(geometry.width<=400){
      expect(labels.every(x=>x.lineCount===1)).toBe(true);
      await expect(rows.first()).toHaveCSS('display','grid');
      const layout=await rows.evaluateAll(items=>items.map(row=>{const title=row.querySelector('th')!.getBoundingClientRect();const cells=[...row.querySelectorAll('td')].map(cell=>cell.getBoundingClientRect());return cells.length===2&&cells.every(cell=>cell.top>=title.bottom-1)&&Math.abs(cells[0]!.top-cells[1]!.top)<1;}));
      expect(layout.every(Boolean)).toBe(true);
      await expect(matrix.locator('.phase-narrow-label').first()).toBeVisible();
      expect(await table.ariaSnapshot()).toContain('cell "11 мс"');
      expect(await table.ariaSnapshot()).not.toContain('cell "p95');
    }else{
      await expect(rows.first()).toHaveCSS('display','table-row');
      await expect(matrix.locator('.phase-narrow-label').first()).not.toBeVisible();
    }
    expect(await page.locator('body').evaluate(body=>body.scrollWidth)).toBeLessThanOrEqual(width);
    await warm.focus();await warm.press('Enter');await expect(warm).toHaveAttribute('aria-pressed','true');await expect(warm).toBeFocused();
    await expect(journal.locator('.pulse-charts [data-series="warm"]')).toHaveCount(4);
    await all.focus();await all.press('Space');await expect(all).toHaveAttribute('aria-pressed','true');
  }
  expect(await table.getByRole('cell').evaluateAll(cells=>cells.every(cell=>cell.getAttribute('headers')?.split(' ').every(id=>!!document.getElementById(id))))).toBe(true);
  await page.setViewportSize({width:390,height:844});
  await matrix.getByRole('button',{name:'Запись',exact:true}).click();
  for(const label of await matrix.locator('.phase-row td:nth-child(3) .phase-narrow-label').allTextContents())expect(label).toBe('Записей в БД');
  await expect(matrix.locator('.phase-row.phase-cold td b')).toHaveText(['202 мс','20']);
  expect(errors).toEqual([]);
});


test('maximum HTTP fixture compares observed normalized SQL, never a fixed budget or matched percentage',async({page})=>{
  await page.addInitScript(()=>localStorage.setItem('oracache-language','ru'));await staticBundle(page);
  const base=mixedPhaseFixture();const settings=maximumDraft(base.settings,true,true);
  const results=base.results!.map((r,i)=>{const p=r.pulse!;return {...r,requests:100+i*20,success:100+i*20,pulse:{...p,missing:0,pg_updates:20,ops:{...p.ops,update:20},offered_ms:1000,duration_ms:1120,latency_method:'histogram-upper-bound-v1',read:{...p.read,sent:80+i*20,success:80+i*20},write:{...p.write}}};});
  const current:Run={...base,settings:{...settings,requests:0},completed:3000,total:3000,results};
  await page.route('**/api/v1/**',async route=>{expect(route.request().method()).toBe('GET');switch(new URL(route.request().url()).pathname){
    case '/api/v1/config':return route.fulfill({json:configFixture});case '/api/v1/snapshot':return route.fulfill({json:snapshotFixture()});case '/api/v1/benchmark/runs/current':return route.fulfill({json:current});case '/api/v1/benchmark/runs/history':return route.fulfill({json:[]});case '/api/v1/benchmark/topology':return route.fulfill({json:topologyFixture});default:return route.fulfill({status:404,json:{error:'No fixture data'}});
  }});
  await page.goto(fixtureOrigin+'/benchmark');const matrix=page.locator('.phase-evidence');
  await expect(matrix.getByRole('columnheader',{name:/Чтений БД \/ 100 успешных/})).toBeVisible();
  await expect(matrix.locator('.phase-row.phase-direct td b')).toHaveText(['11 мс','100']);
  await expect(matrix.locator('.phase-row.phase-cold td b')).toHaveText(['22 мс','22']);
  await expect(matrix.locator('.phase-row.phase-warm td b')).toHaveText(['33 мс','0']);
  await expect(matrix.locator('.phase-change')).toHaveCount(0);
  await expect(matrix.locator('.phase-basis')).toContainText('оценка верхней границы');
  await expect(page.locator('.pulse-node.generator .pulse-target')).toHaveText(['Максимум','Максимум']);
  await page.setViewportSize({width:390,height:844});expect(await page.locator('body').evaluate(el=>el.scrollWidth)).toBeLessThanOrEqual(390);
});
