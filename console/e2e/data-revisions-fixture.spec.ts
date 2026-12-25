import {expect,test} from '@playwright/test';
import {fileURLToPath} from 'node:url';

test('current MISS preserves explicit retained history, never invents CAS metadata as a stored value',async({page})=>{
  const origin='http://oracache-revisions-fixture.test';const calls:string[]=[];const errors:string[]=[];
  page.on('pageerror',error=>errors.push(error.message));
  await page.addInitScript(()=>localStorage.setItem('oracache-language','en'));
  await page.route('**/*',async route=>{
    const request=route.request(),url=new URL(request.url());
    if(url.origin!==origin)return route.abort();
    if(url.pathname==='/api/v1/config')return route.fulfill({json:{profile:'fixture',version:'fixture',regions:[{id:'region-a',gateway:'fixture:28080'}],grafana:'',write_enabled:true,docker_writes:false,image:'',network:''}});
    if(url.pathname==='/api/v1/snapshot')return route.fulfill({json:{at:new Date().toISOString(),topology_at:new Date().toISOString(),control:'connecting',docker:'',monitoring:'',grafana:'',config:null,routes:null,metrics:null,containers:null,events:[]}});
    if(url.pathname==='/api/v1/data/get'){
      expect(request.method()).toBe('POST');const body=request.postDataJSON();expect(body.include_retained_revs).toBe(true);expect(url.searchParams.get('region')).toBe('region-a');calls.push(body.rev);
      const result=body.rev==='0'?{status:'GET_STATUS_MISS',latest_rev:'5',retained_revs:['4','3']}:body.rev==='4'?{status:'GET_STATUS_HIT',rev:'4',latest_rev:'5',data:'aGlzdG9yeQ=='}:{status:'GET_STATUS_VERSION_NOT_FOUND',latest_rev:'5'};
      return route.fulfill({json:{transport:'OK',duration_ms:1,result}});
    }
    if(url.pathname.startsWith('/api/'))return route.fulfill({status:404,json:{error:'No fixture data'}});
    const asset=/^\/(?:assets\/[A-Za-z0-9._-]+|logo\.svg|favicon\.ico)$/.test(url.pathname)?url.pathname:'/index.html';
    try{return await route.fulfill({path:fileURLToPath(new URL('../dist'+asset,import.meta.url))});}catch{return route.fulfill({status:404});}
  });
  await page.goto(origin+'/data');
  await page.getByRole('textbox',{name:'Cache key'}).fill('fixture:expired');
  await page.getByRole('button',{name:'GET',exact:true}).click();
  const list=page.locator('.version-list');
  await expect(page.locator('.value-meta')).toContainText('CAS revision 5');
  await expect(page.locator('.editor-empty')).toContainText('No current value');
  await expect(list.locator('strong')).toHaveText(['4','3']);
  await expect(list.locator('.pill')).toHaveCount(0);
  await page.getByRole('button',{name:'PUT',exact:true}).click();
  await expect(page.getByRole('textbox',{name:'Expected revision'})).toHaveValue('5');
  await page.getByRole('button',{name:'Cancel edit'}).click();
  await list.getByRole('button',{name:'4',exact:true}).click();
  await expect(list.locator('strong')).toHaveText(['4']);
  await expect(page.locator('.value-meta')).toContainText('Version 4');
  await expect(page.locator('.editor-area')).toContainText('history');
  await page.getByRole('textbox',{name:'Revision',exact:true}).fill('5');
  await page.getByRole('button',{name:'GET',exact:true}).click();
  await expect(list).toHaveCount(0);
  await expect(page.locator('.value-meta')).toContainText('CAS revision 5');
  expect(calls).toEqual(['0','4','5']);expect(errors).toEqual([]);
});
