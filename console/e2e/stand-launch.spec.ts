import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { expect, test, type Page } from '@playwright/test';

// Standalone fixture: no Compose, no actual controller, no network to localhost.
const html = readFileSync(new URL('../../scripts/profile-stand-launch.html', import.meta.url), 'utf8');
const hash = (tag: 'script'|'style') => { const body=html.split(`<${tag}>`)[1]?.split(`</${tag}>`)[0]; if(!body)throw Error('Missing fixture '+tag);return createHash('sha256').update(body).digest('base64'); };
const csp = `default-src 'self'; frame-ancestors 'none'; base-uri 'none'; object-src 'none'; script-src 'sha256-${hash('script')}'; style-src 'sha256-${hash('style')}'`;
const origin = 'http://stand.fixture.test';
const cfg = {regions:1,partitions:1,replicas:3,gateways:1,profile_count:10000,shared_buffers_mb:128};
const limits = {regions:[1,2,3,4],partitions:[1,2,4],replicas:[1,3],gateways:[1,2],profile_count:[10000,100000,1000000],shared_buffers_mb:[16,32,64,128,256],max_nodes:12};
type State = { state:string; stage:string; busy:boolean; requested:typeof cfg; actual:null|typeof cfg; revision:number; run_active:boolean|null; error?:string };
test.setTimeout(20_000);
const initial: State = {state:'stopped',stage:'idle',busy:false,requested:cfg,actual:null,revision:0,run_active:null};
async function fixture(page:Page, initialState:State=initial, lang='ru') {
  const posts:{path:string;data:unknown;header:string|undefined}[]=[];
  const errors:string[]=[];
  let state={...initialState};
  page.on('pageerror',error=>errors.push(error.message));
  await page.addInitScript(value=>{localStorage.setItem('oracache-language',value);localStorage.setItem('oracache-theme','system');},lang);
  await page.route(`${origin}/**`, async route=>{
    const path=new URL(route.request().url()).pathname;
    if(path==='/benchmark') {await route.fulfill({status:200,contentType:'text/html; charset=utf-8',body:html,headers:{'Content-Security-Policy':csp}});return;}
    if(path==='/api/v1/demo-stand/status') {await route.fulfill({json:{...state,limits}});return;}
    if(route.request().method()==='POST'&&path.startsWith('/api/v1/demo-stand/')){
      posts.push({path,data:route.request().postDataJSON(),header:route.request().headers()['x-stand-action']});
      state={...state,busy:true,state:'changing',stage:'starting'};
      await route.fulfill({status:202,json:{...state,limits}});return;
    }
    await route.fulfill({status:503,json:{error:'fixture only'}});
  });
  await page.goto(`${origin}/benchmark`);
  return {posts,errors,setState:(next:State)=>{state=next;}};
}

test('first launch uses one click, real fixed settings, local preference and CSP', async ({page})=>{
  const {posts,errors}=await fixture(page);
  await expect(page.getByRole('heading',{name:'Демонстрационный стенд'})).toBeVisible();
  await expect(page.getByRole('button',{name:'Запустить стенд'})).toBeEnabled();
  await expect(page.locator('#settings')).not.toHaveAttribute('open','');
  if(process.env.STAND_LAUNCH_SCREENSHOTS)await page.screenshot({path:process.env.STAND_LAUNCH_SCREENSHOTS+'/launch-desktop.png'});
  await page.getByRole('button',{name:'Запустить стенд'}).click();
  await expect.poll(()=>posts.length).toBe(1);
  expect(posts[0]).toEqual({path:'/api/v1/demo-stand/apply',data:cfg,header:'1'});
  await expect(page.getByRole('button',{name:'Запустить стенд'})).toBeDisabled();
  await expect(page.getByText('Собираем и запускаем контейнеры…')).toBeVisible();
  await expect(page.locator('dialog')).not.toBeVisible();
  expect(errors).toEqual([]);
});

test('an existing stand shows the exact changed settings before restart',async({page})=>{
  const {posts,errors}=await fixture(page,{...initial,revision:2,state:'running',stage:'ready',actual:cfg,run_active:false});
  await page.getByText('Настроить стенд',{exact:true}).click();
  await page.getByLabel('Регионы',{exact:true}).selectOption('2');
  await page.getByLabel('Буферы БД (МиБ)').selectOption('32');
  await page.getByRole('button',{name:'Применить и перезапустить'}).click();
  await expect(page.getByRole('dialog')).toBeVisible();
  await page.emulateMedia({colorScheme:'dark'});
  await expect(page.locator('html')).toHaveAttribute('data-theme','dark');
  if(process.env.STAND_LAUNCH_SCREENSHOTS)await page.screenshot({path:process.env.STAND_LAUNCH_SCREENSHOTS+'/launch-dark-confirm.png'});
  await expect(page.locator('#diff')).toContainText('1 → 2');
  await expect(page.locator('#diff')).toContainText('128 → 32');
  expect(posts).toHaveLength(0);
  await page.getByRole('button',{name:'Отмена'}).click();
  expect(posts).toHaveLength(0);
  await page.getByRole('button',{name:'Применить и перезапустить'}).click();
  await page.getByRole('button',{name:'Продолжить'}).click();
  await expect.poll(()=>posts.length).toBe(1);
  expect(posts[0]?.data).toEqual({...cfg,regions:2,shared_buffers_mb:32});
  expect(errors).toEqual([]);
});

test('active or unknown run status blocks all controls; mobile language remains usable',async({page})=>{
  await page.setViewportSize({width:390,height:844});
  const {posts,setState,errors}=await fixture(page,{...initial,revision:2,state:'running',stage:'ready',actual:cfg,run_active:null},'en');
  await expect(page.getByText('Cannot confirm that the active stand is idle.')).toBeVisible();
  await expect(page.getByRole('button',{name:'Restart stand'})).toBeDisabled();
  await expect(page.getByRole('button',{name:'Stop stand'})).toBeDisabled();
  await page.getByRole('button',{name:'RU',exact:true}).click();
  await expect(page.getByRole('heading',{name:'Демонстрационный стенд'})).toBeVisible();
  setState({...initial,revision:2,state:'running',stage:'ready',actual:cfg,run_active:true});
  await expect(page.getByText('Идёт тест. Дождитесь завершения.')).toBeVisible();
  await expect(page.getByRole('button',{name:'Перезапустить стенд'})).toBeDisabled();
  await page.getByText('Настроить стенд',{exact:true}).click();
  await expect(page.getByLabel('Регионы',{exact:true})).toBeDisabled();
  expect(await page.evaluate(()=>document.documentElement.scrollWidth)).toBeLessThanOrEqual(390);
  if(process.env.STAND_LAUNCH_SCREENSHOTS)await page.screenshot({path:process.env.STAND_LAUNCH_SCREENSHOTS+'/launch-mobile.png',fullPage:true});
  expect(posts).toHaveLength(0);
  expect(errors).toEqual([]);
});
