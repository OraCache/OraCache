import {expect,type Locator,type Page} from '@playwright/test';
import {readFile} from 'node:fs/promises';

/** Verify download contents are the exact original terminal JSON from the
 * generator, not a reconstruction from parsed or summarized UI state. */
export async function downloadRawRecord(page:Page,scope:Page|Locator=page):Promise<string> {
  const pending=page.waitForEvent('download');
  await scope.getByRole('button',{name:'Скачать JSON прогона',exact:true}).click();
  const file=await pending,raw=await readFile((await file.path())!,'utf8');
  const id=JSON.parse(raw).id as string;
  expect(id).toMatch(/^[a-f0-9]{32}$/);
  const original=await page.request.get(`/api/v1/benchmark/runs/${id}`);
  expect(original.ok()).toBe(true);
  expect(raw).toBe(await original.text());
  return raw;
}
