import {openAdvanced,openTechnicalReport,setManualConcurrency} from './benchmark-controls';
import { expect, test } from '@playwright/test';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';

test.skip(process.env.CONSOLE_TEST_PROFILE_BENCHMARK !== '1', 'Run on the dedicated profile benchmark stack');

interface Measurement {
  mode: 'direct' | 'cold' | 'warm'; requests: number; success: number; errors: number;
  db_selects: number; pg_selects: number; hits: number; misses: number;
  p50_ms: number; p95_ms: number; p99_ms: number; rps: number; hit_rate: number;
}
interface CompletedRun {
  state: string; settings: { view: string }; results: Measurement[];
}

test('reads actual profiles and compares two reproducible workloads', async ({ page }) => {
  const pageErrors: string[] = [];
  page.on('pageerror', error => pageErrors.push(error.message));
  page.on('console', event => { if (event.type() === 'error') pageErrors.push(event.text()); });
  const capture = process.env.CONSOLE_SCREENSHOTS;
  if (capture) {
    await mkdir(capture, { recursive: true });
    await page.setViewportSize({ width: 1680, height: 1050 });
  }
  await page.goto('/benchmark');
  await expect(page.getByRole('heading', { name: 'Cache Benchmark' })).toBeVisible();
  const compare = page.getByRole('button', { name: 'Compare modes' });
  await expect(compare).toBeEnabled({ timeout: 30_000 });
  await openAdvanced(page);
  await expect(page.getByRole('combobox', { name: 'Workload', exact: true })).toHaveValue('overview');
  await openTechnicalReport(page);
  await page.getByText('Inspect a profile',{exact:true}).click();
  const read = page.getByRole('button', { name: 'Read profile' });
  const profile = page.locator('.benchmark-profile-result');
  const readPath = page.getByRole('combobox', { name: 'Read path' });
  await readPath.selectOption('direct');
  await read.click();
  await expect(profile.getByText('direct', { exact: true })).toBeVisible();
  await expect(profile.getByText('SQL SELECTs: 1')).toBeVisible();
  await profile.getByText('Complete JSON response',{exact:true}).click();
  const directPayload = JSON.parse((await profile.locator('pre').textContent())!) as { city: string; connections?: unknown; activity?: unknown };
  expect(directPayload.connections).toBeDefined();
  expect(directPayload.activity).toBeDefined();
  // Repost the same city to clear both manual cache views, without changing the sample data.
  const invalidate = await page.request.post('/api/v1/benchmark/profiles/1', {
    headers: { Origin: new URL(page.url()).origin, 'Content-Type': 'application/json' },
    data: { city: directPayload.city },
  });
  expect(invalidate.ok()).toBe(true);
  await readPath.selectOption('cache');
  await read.click();
  await expect(profile.getByText('miss', { exact: true })).toBeVisible();
  await expect(profile.getByText('SQL SELECTs: 1')).toBeVisible();
  expect(JSON.parse((await profile.locator('pre').textContent())!)).toEqual(directPayload);
  await read.click();
  await expect(profile.getByText('hit', { exact: true })).toBeVisible();
  await expect(profile.getByText('SQL SELECTs: 0')).toBeVisible();
  expect(JSON.parse((await profile.locator('pre').textContent())!)).toEqual(directPayload);
  if (capture) await page.screenshot({ path: join(capture, 'profile-hit.png'), fullPage: true });

  const details=page.locator('.cockpit-details-drawer');
  await openTechnicalReport(page);
  await expect(details).toHaveAttribute('open','');
  await page.getByLabel('Requests per stage').fill('400');
  await setManualConcurrency(page);
  await page.getByLabel('Concurrent requests').fill('8');
  await page.getByLabel('Read requests / sec').fill('200');
  for (const view of ['overview', 'basic'] as const) {
    await page.getByRole('combobox', { name: 'Workload', exact: true }).selectOption(view);
    const started = page.waitForResponse(response => response.url().endsWith('/api/v1/benchmark/runs') && response.request().method() === 'POST');
    await compare.click();
    expect((await started).status()).toBe(202);
    await expect(page.getByRole('button', { name: 'Running…' })).toBeDisabled();
    await expect(read).toBeDisabled();
    await expect(page.locator('.cockpit-stages li[data-stage="direct"][data-state="active"]')).toBeVisible({timeout:12_000});
    await expect(page.locator('.cockpit-face[data-accent="teal"][data-measured="true"] .cockpit-dial-fill')).toBeVisible({timeout:12_000});
    await expect(details.locator('.phase-band[data-state="live"]')).toBeVisible({ timeout: 12_000 });
    await expect(page.locator('.phase-band[data-state="live"] .band-fill')).toBeVisible();
    if (capture) await page.screenshot({path:join(capture, `benchmark-${view}-live.png`), fullPage: true});
    await expect(page.locator('.cockpit-observation-label')).toHaveText('Comparison complete',{timeout:35_000});
    const res = await page.request.get('/api/v1/benchmark/runs/current');
    expect(res.ok()).toBe(true);
    const run = await res.json() as CompletedRun;
    expect(run.state).toBe('done');
    expect(run.settings.view).toBe(view);
    expect(run.results.map(r => r.mode)).toEqual(['direct', 'cold', 'warm']);
    const [direct, cold, warm] = run.results;
    expect(direct?.pg_selects).toBe(400);
    expect(cold?.pg_selects).toBeGreaterThan(0);
    expect(cold?.pg_selects).toBeLessThan(400);
    expect(warm?.pg_selects).toBe(0);
    expect(warm?.hit_rate).toBe(1);
    for (const result of run.results) {
      expect(result.success).toBe(400);
      expect(result.errors).toBe(0);
      expect(result.db_selects).toBe(result.pg_selects);
      expect(result.p50_ms).toBeGreaterThan(0);
      expect(result.p95_ms).toBeGreaterThanOrEqual(result.p50_ms);
      expect(result.p99_ms).toBeGreaterThanOrEqual(result.p95_ms);
      expect(result.rps).toBeGreaterThan(0);
    }
    await expect(page.locator('.cockpit-stages li[data-stage="warm"]')).toHaveAttribute('data-state','done');
    await expect(page.locator('.cockpit-face[data-accent="teal"] .cockpit-dial-numbers strong')).toHaveAttribute('data-value',String(warm!.rps));
    await expect(page.locator('.cockpit-face[data-accent="amber"] .cockpit-dial-numbers strong')).toHaveAttribute('data-value','0');
    await expect(details.locator('.instrument-comparison')).toContainText('−100.0%');
    const methodology = page.locator('.cockpit-details-drawer > details').filter({has:page.getByText('Run methodology',{exact:true})});
    if (!await methodology.getAttribute('open').then(value=>value!==null)) await methodology.locator('summary').click();
    await expect(methodology.getByText(view === 'overview' ? /Profile overview · 400 requests/ : /Basic profile · 400 requests/)).toBeVisible();
    expect(await page.locator('body').evaluate(body => body.scrollWidth)).toBeLessThanOrEqual(page.viewportSize()?.width ?? 1366);
    if (capture) await page.screenshot({ path: join(capture, `benchmark-${view}-dark.png`), fullPage: true });
    console.log(JSON.stringify({ view, results: run.results }));
  }
  await page.getByRole('button', { name: 'Cycle theme' }).click();
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'light');
  await page.setViewportSize({ width: 1280, height: 800 });
  expect(await page.locator('body').evaluate(body => body.scrollWidth)).toBeLessThanOrEqual(1280);
  if (capture) await page.screenshot({ path: join(capture, 'benchmark-basic-light.png'), fullPage: true });
  expect(pageErrors).toEqual([]);
});
