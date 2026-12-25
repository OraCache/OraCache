import { expect, test } from '@playwright/test';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import { execFileSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import {expectedConsoleFixture,expectFixtureMap,expectFixtureOutbox} from './console-topology-fixture';

const capture = process.env.CONSOLE_SCREENSHOTS;
const testKey = `console:qa:${crypto.randomUUID().slice(0, 8)}`;
const nodeId = 'console-qa-node';
const groupA = 'region-a/shard-0/replication-1';
const groupB = 'region-b/shard-0/replication-1';

test('shows the live overview, topology, infrastructure, monitoring, and regional grpcui', async ({ page }) => {
  const fixture=expectedConsoleFixture();
  const errors: string[] = [];
  page.on('pageerror', error => errors.push(error.message));
  if (capture) await page.setViewportSize({ width: 1920, height: 1080 });
  await page.goto('/overview');
  await expect(page.getByRole('heading', { name: 'Cluster Overview' })).toBeVisible();
  await expect(page.locator('.summary').getByText('Healthy')).toBeVisible();
  await expect(page.getByRole('heading', { name: 'Regional route maps' })).toBeVisible();
  await expect(page.getByText('Write to region-a')).toBeVisible();
  await expect(page.getByRole('heading', { name: 'Recent Events' })).toBeVisible();
  await expect(page.getByRole('button', { name: 'Geographic Map' })).toHaveCount(0);
  if (capture) {
    await mkdir(capture, { recursive: true });
    await page.screenshot({ path: join(capture, 'overview-dark.png') });
  }
  await page.getByRole('link', { name: 'Open Topology' }).click();
  await expect(page.getByRole('heading', { name: 'Cluster Topology' })).toBeVisible();
  await expect(page.getByRole('heading', { name: 'Recent Events' })).toHaveCount(0);
  await expect(page.getByRole('heading', { name: /^Node: / })).toBeVisible();
  await expect(page.getByText('Logical locations · illustrative coordinates')).toBeVisible();
  await expectFixtureMap(page,fixture);
  const width = await page.locator('body').evaluate(body => body.scrollWidth);
  expect(width).toBeLessThanOrEqual(page.viewportSize()?.width ?? 1366);
  const labels = await page.locator('.map-viewport .map-region').evaluateAll(cards => cards.map(card => {
    const { left, top, right, bottom } = card.getBoundingClientRect();
    return { left, top, right, bottom };
  }));
  for (const [i,first] of labels.entries()) for (const second of labels.slice(i+1))
    expect(first.right<=second.left||second.right<=first.left||first.bottom<=second.top||second.bottom<=first.top).toBe(true);
  await page.getByRole('button', { name: 'Zoom in' }).click();
  await page.getByRole('button', { name: 'Fit regions' }).click();
  if (capture) {
    await page.screenshot({ path: join(capture, 'topology-dark.png') });
    await page.setViewportSize({ width: 1366, height: 768 });
  }
  await page.getByRole('button', { name: 'Cycle theme' }).click();
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'light');
  await page.reload();
  await expect(page.locator('html')).toHaveAttribute('data-theme', 'light');
  await expectFixtureMap(page,fixture);
  expect(await page.locator('body').evaluate(body => body.scrollWidth)).toBeLessThanOrEqual(1366);
  if (capture) await page.screenshot({ path: join(capture, 'topology-light.png') });
  await page.getByRole('button', { name: 'Logical', exact: true }).click();
  await expect(page.locator('.logical').getByText('Control Plane')).toBeVisible();
  await page.goBack();
  await expectFixtureMap(page,fixture);
  await page.goto('/replication');
  await expectFixtureOutbox(page,fixture);
  await page.getByRole('link', { name: 'Containers', exact: true }).click();
  await page.getByRole('button', { name: /-a-1-1$/ }).click();
  await expect(page.getByRole('heading', { name: 'Container Inspector' })).toBeVisible();
  await expect(page.getByText(/28091\/tcp/).last()).toBeVisible();
  await page.getByRole('link', { name: 'View Logs' }).click();
  await expect(page.getByRole('heading', { name: 'Container Logs' })).toBeVisible();
  await expect(page.getByLabel('Container log output')).toContainText(/raft|node|listening/i);

  await page.goto('/grafana');
  await expect(page.locator('dd').filter({ hasText: /^connected$/ })).toHaveCount(2, { timeout: 25000 });
  const dashboard = await page.getByRole('link', { name: 'region-a' }).getAttribute('href');
  expect(dashboard).toContain('var-region=region-a');

  await page.goto('/grpcui/region-a/');
  await expect(page.getByRole('heading', { name: /grpc web ui/i })).toBeVisible();
  const getMethod = page.locator('#grpc-method-combobox');
  await getMethod.fill('Get');
  await page.locator('li.ui-menu-item').filter({ hasText: /^Get$/ }).click();
  await page.getByRole('link', { name: 'Request Form' }).click();
  await expect(page.locator('#grpc-request-form th').first()).toHaveText('gateway.v1.GetRequest');
  await page.getByRole('link', { name: 'Raw Request' }).click();
  const requestTab = page.locator('#grpc-request-raw-tab');
  const rawRequest = requestTab.locator('textarea');
  await rawRequest.fill(JSON.stringify({ key: testKey }));
  await rawRequest.blur();
  await expect(page.locator('#grpc-curl-text')).toContainText(testKey);
  const rpc = page.waitForResponse(response => response.url().includes('/invoke/gateway.v1.CacheGateway.Get'));
  await requestTab.getByRole('button', { name: 'Invoke', exact: true }).click();
  const result = await rpc;
  expect(result.status(), await result.text()).toBe(200);
  expect(await result.text()).toContain('GET_STATUS_MISS');
  expect(errors).toEqual([]);
});

test('writes, reads, compares, and deletes actual retained revisions', async ({ page }) => {
  await page.goto('/data');
  const key = page.getByRole('textbox', { name: 'Cache key' });
  const result = page.locator('.value-panel .panel-title .badge');
  const editor = page.getByRole('textbox', { name: 'Cache value' });
  await expect(page.getByRole('button', { name: 'Create Key' })).toBeEnabled();
  await page.getByRole('button', { name: 'Create Key' }).click();
  await key.fill(testKey);
  await editor.fill('{\n  "name": "OraCache Console",\n  "region": "region-a",\n  "verified": true\n}');
  await page.getByRole('button', { name: 'PUT', exact: true }).click();
  await expect(result).toHaveText('OK');
  const first = await page.locator('.version-list strong').first().innerText();
  await page.getByRole('button', { name: 'GET', exact: true }).click();
  await expect(result).toHaveText('HIT');
  await page.getByRole('button', { name: 'Edit Value' }).click();
  await page.getByRole('textbox', { name: 'Expected revision' }).fill('18446744073709551615');
  await page.getByRole('button', { name: 'Save value' }).click();
  await expect(result).toHaveText('CONFLICT');
  await page.getByRole('textbox', { name: 'Expected revision' }).fill(first);
  await editor.fill('{\n  "name": "OraCache Console",\n  "region": "region-a",\n  "verified": true,\n  "version": 2\n}');
  await page.getByRole('button', { name: 'Save value' }).click();
  await expect(result).toHaveText('OK');
  await expect(page.locator('.version-list button')).toHaveCount(2);
  const second = await page.locator('.version-list strong').first().innerText();
  await page.getByRole('textbox', { name: 'Revision', exact: true }).fill(first);
  await page.getByRole('button', { name: 'GET', exact: true }).click();
  await expect(result).toHaveText('HIT');
  await expect(page.locator('.value-meta')).toContainText(`Version ${first}`);
  await expect(async () => {
    await page.getByRole('button', { name: 'Compare Regions' }).click();
    await expect(page.locator('.comparison-list li').last()).toContainText(second, { timeout: 2500 });
  }).toPass({ timeout: 20000 });
  if (capture) {
    await mkdir(capture, { recursive: true });
    await page.setViewportSize({ width: 1920, height: 1080 });
    await page.getByRole('textbox', { name: 'Revision', exact: true }).fill(second);
    await page.getByRole('button', { name: 'GET', exact: true }).click();
    await expect(page.locator('.value-meta')).toContainText(`Version ${second}`);
    await page.screenshot({ path: join(capture, 'data-dark.png') });
    await page.setViewportSize({ width: 1366, height: 768 });
    await page.getByRole('button', { name: 'Cycle theme' }).click();
    await expect(page.locator('html')).toHaveAttribute('data-theme', 'light');
    await expect(page.getByRole('button', { name: 'GET', exact: true })).toBeEnabled();
    await page.screenshot({ path: join(capture, 'data-light.png') });
  }
  expect(await page.locator('body').evaluate(body => body.scrollWidth)).toBeLessThanOrEqual(1366);
  await page.getByRole('textbox', { name: 'Revision', exact: true }).fill(first);
  page.once('dialog', dialog => dialog.accept());
  await page.getByRole('button', { name: 'DELETE', exact: true }).click();
  await expect(result).toHaveText('DELETED');
  await expect(page.locator('.version-list button')).toHaveCount(1);
  page.once('dialog', dialog => dialog.accept());
  await page.getByRole('button', { name: 'DELETE', exact: true }).click();
  await expect(result).toHaveText('DELETED');
  await page.getByRole('button', { name: 'GET', exact: true }).click();
  await expect(result).toHaveText('MISS');

  await page.getByRole('button', { name: 'Create Key' }).click();
  await key.fill(testKey + ':binary');
  await page.getByLabel('Value format').selectOption('Hex');
  await editor.fill('00 ff 80');
  await page.getByRole('button', { name: 'Save value' }).click();
  await expect(result).toHaveText('OK');
  await page.getByRole('button', { name: 'Raw', exact: true }).click();
  await expect(page.locator('.editor-output')).toHaveText('00 ff 80');
  page.once('dialog', dialog => dialog.accept());
  await page.getByRole('button', { name: 'DELETE', exact: true }).click();
  await expect(result).toHaveText('DELETED');
});

test('attaches a prestarted project Storage Node', async ({ page }) => {
  const project = disposableProject();
  const base = fileURLToPath(new URL('../../compose.replication.yaml', import.meta.url));
  execFileSync('docker', ['compose', '-p', project, '-f', base, '--profile', 'learner',
    'up', '-d', '--no-build', '--no-deps', 'a-4'], { stdio: 'ignore' });
  await page.goto('/nodes');
  await page.getByRole('button', { name: 'Add Node' }).click();
  await page.getByLabel('Regional group').selectOption(groupA);
  await page.getByLabel('Provisioning mode').selectOption('attach');
  await page.getByRole('textbox', { name: 'Node ID' }).fill('a-4');
  const membership: { config: { memberships: readonly { group_id: string; removed_ids?: readonly string[] }[] } } =
    await (await page.request.get('/api/v1/snapshot')).json();
  // Everyone on this profile starts a-4 with ID 4. Use a fresh project for this case.
  expect(membership.config.memberships.find(item => item.group_id === groupA)?.removed_ids ?? []).not.toContain('4');
  await page.getByRole('textbox', { name: 'Raft Peer ID' }).fill('4');
  await page.getByRole('button', { name: 'Review operation' }).click();
  await page.getByRole('button', { name: 'Confirm operation' }).click();
  const details = page.locator('.panel').filter({ has: page.getByRole('heading', { name: 'Operation details' }) });
  await expect(details.getByText('Completed', { exact: true }).first()).toBeVisible({ timeout: 70000 });
  await page.goto('/nodes');
  const row = page.getByRole('row').filter({ has: page.getByRole('link', { name: 'a-4', exact: true }) });
  await expect(row.getByText('Learner', { exact: true })).toBeVisible();
  await row.getByRole('button', { name: 'Remove' }).click();
  await expect(page.getByRole('checkbox', { name: /Remove the managed container/ })).toHaveCount(0);
  await page.getByRole('button', { name: 'Review operation' }).click();
  await page.getByRole('button', { name: 'Confirm operation' }).click();
  await expect(details.getByText('Completed', { exact: true }).first()).toBeVisible({ timeout: 70000 });
});

test('admits a Docker learner, observes discovery, promotes, and removes it safely', async ({ page, request }) => {
  await page.goto('/nodes');
  await expect(page.getByRole('button', { name: 'Add Node' })).toBeEnabled();
  await page.getByRole('button', { name: 'Add Node' }).click();
  await expect(page.getByRole('heading', { name: 'Add Storage Node' })).toBeVisible();
  await page.getByLabel('Regional group').selectOption(groupA);
  await page.getByRole('textbox', { name: 'Node ID' }).fill(nodeId);
  await page.getByRole('button', { name: 'Review operation' }).click();
  await page.getByRole('button', { name: 'Confirm operation' }).click();
  const details = page.locator('.panel').filter({ has: page.getByRole('heading', { name: 'Operation details' }) });
  await expect(details.getByText('Completed', { exact: true }).first()).toBeVisible({ timeout: 70_000 });
  await page.goto('/nodes');
  const row = page.getByRole('row').filter({ has: page.getByRole('link', { name: nodeId, exact: true }) });
  await expect(row.getByText('Learner', { exact: true })).toBeVisible();
  await expect(row.getByText('Learner · no client route')).toBeVisible();
  await expect(row.getByText('Prometheus scraped')).toBeVisible({ timeout: 25_000 });
  await page.goto('/containers');
  await expect(page.getByRole('button', { name: new RegExp(nodeId+'$') })).toBeVisible();
  await page.goto('/nodes');
  const promote = row.getByRole('button', { name: 'Promote' });
  await expect(promote).toBeEnabled({ timeout: 25000 });
  await promote.click();
  await page.getByRole('button', { name: 'Review operation' }).click();
  await page.getByRole('button', { name: 'Confirm operation' }).click();
  await expect(details.getByText('Completed', { exact: true }).first()).toBeVisible({ timeout: 70_000 });
  await page.goto('/nodes');
  await expect(row.getByText('Follower', { exact: true })).toBeVisible();
  await row.getByRole('button', { name: 'Remove' }).click();
  await page.getByRole('checkbox', { name: /Remove the managed container/ }).check();
  await page.getByRole('button', { name: 'Review operation' }).click();
  await page.getByRole('button', { name: 'Confirm operation' }).click();
  await expect(details.getByText('Completed', { exact: true }).first()).toBeVisible({ timeout: 70_000 });
  await expect.poll(async () => {
    const view: { containers: readonly { node?: string }[]; metrics: readonly { metric: { node_id?: string; console_metric?: string } }[] } =
      await (await request.get('/api/v1/snapshot')).json();
    return view.containers.some(item => item.node === nodeId) ||
      view.metrics.some(item => item.metric.node_id === nodeId && item.metric.console_metric === 'up');
  }, { timeout: 25_000 }).toBe(false);
});

test('rejects cross-origin writes and arbitrary Docker targets', async ({ request }) => {
  expect((await request.post('/api/v1/data/put?region=region-a', {
    headers: { Origin: 'https://external.invalid' }, data: { key: testKey, data: 'YQ==' },
  })).status()).toBe(403);
  expect((await request.get('/api/v1/infrastructure/containers/not-a-container/inspect')).status()).toBe(400);
  expect((await request.get('/grpcui/region-a/invoke/membership.v1.MembershipAdmin.ChangeMembership')).status()).toBe(403);
});

function disposableProject(): string {
  const project = process.env.CONSOLE_TEST_PROJECT ?? '';
  if (!/^oracache-console-e2e-[a-f0-9]{8}$/.test(project)) throw new Error('Run against a disposable project using make console-e2e.');
  return project;
}

test('replaces a voter with a synchronized learner and removes the former managed container', async ({ page }) => {
  test.setTimeout(190_000);
  const first = 'console-b-voter';
  const second = 'console-b-learner';
  const row = (id: string) => page.getByRole('row').filter({ has: page.getByRole('link', { name: id, exact: true }) });
  const details = page.locator('.panel').filter({ has: page.getByRole('heading', { name: 'Operation details' }) });
  const submit = async () => {
    await page.getByRole('button', { name: 'Review operation' }).click();
    await page.getByRole('button', { name: 'Confirm operation' }).click();
    await expect(details.getByText('Completed', { exact: true }).first()).toBeVisible({ timeout: 70000 });
    await page.goto('/nodes');
  };
  const add = async (id: string) => {
    await page.getByRole('button', { name: 'Add Node' }).click();
    await page.getByLabel('Regional group').selectOption(groupB);
    await page.getByRole('textbox', { name: 'Node ID' }).fill(id);
    await submit();
    await expect(row(id).getByRole('button', { name: 'Promote' })).toBeEnabled({ timeout: 25000 });
  };
  await page.goto('/nodes');
  await add(first);
  await row(first).getByRole('button', { name: 'Promote' }).click();
  await submit();
  await add(second);
  await row(first).getByRole('button', { name: 'Replace' }).click();
  const learner = page.getByLabel('Learner to promote');
  const option = learner.getByRole('option', { name: new RegExp(second) });
  const peer = await option.getAttribute('value');
  expect(peer).not.toBeNull();
  await learner.selectOption(peer ?? '');
  await page.getByRole('checkbox', { name: /Remove the managed container/ }).check();
  await submit();
  await expect(row(first)).toHaveCount(0);
  await expect(row(second).getByText('Follower', { exact: true })).toBeVisible();
  await page.goto('/containers');
  await expect(page.getByRole('button', { name: new RegExp(second+'$') })).toBeVisible();
  await expect(page.getByRole('button', { name: new RegExp(first+'$') })).toHaveCount(0);
  await page.goto('/nodes');
  await row(second).getByRole('button', { name: 'Remove' }).click();
  await page.getByRole('checkbox', { name: /Remove the managed container/ }).check();
  await submit();
});

test('keeps cache reads available during dependency outages', async ({ page, request, baseURL }) => {
  test.setTimeout(170_000);
  const project = disposableProject();
  const fixture=expectedConsoleFixture();
  const services = ['oracache-docker-provisioner', 'cp-api', 'prometheus', 'grafana'];
  const containers = services.map(service => `${project}-${service}-1`);
  const control = async () => {
    const response = await request.get('/api/v1/snapshot');
    return response.json();
  };
  await expect.poll(async () => (await control()).control).toBe('connected');
  await page.goto('/topology');
  await expectFixtureMap(page,fixture);
  execFileSync('docker', ['stop', ...containers], { stdio: 'ignore' });
  try {
    await page.goto('/overview');
    await expect(page.locator('.summary').getByText('Stale')).toBeVisible({ timeout: 15_000 });
    await page.getByRole('link', { name: 'Open Topology' }).click();
    await expect(page.getByRole('alert')).toContainText('Last topology at');
    await expect.poll(async () => {
      const view: { docker: string; monitoring: string; grafana: string } = await control();
      return [view.docker, view.monitoring, view.grafana];
    }).toEqual(['unavailable', 'unavailable', 'unavailable']);
    // Last CP catalog remains visible; unavailable Prometheus has no current edges.
    await expectFixtureMap(page,fixture,false);
    const result = await request.post('/api/v1/data/get?region=region-b', {
      headers: { Origin: baseURL ?? '' }, data: { key: testKey + ':outage' },
    });
    expect(result.status()).toBe(200);
    expect(await result.text()).toContain('GET_STATUS_MISS');
  } finally {
    execFileSync('docker', ['start', ...containers], { stdio: 'ignore' });
  }
  // After a Docker address change gRPC can wait 30s before resolving DNS again.
  await expect.poll(async () => (await control()).control, { timeout: 65_000 }).toBe('connected');
  await expect.poll(async () => (await control()).monitoring, { timeout: 25000 }).toBe('connected');
  await page.goto('/topology');
  await expectFixtureMap(page,fixture);
  await page.goto('/replication');
  await expectFixtureOutbox(page,fixture);
});

test('retains and reconciles the same admission operation across a console restart', async ({ page }) => {
  test.setTimeout(130_000);
  const project = disposableProject();
  const node = 'console-recovery-learner';
  const provisioner = `${project}-oracache-docker-provisioner-1`;
  const backend = `${project}-oracache-console-1`;
  const details = page.locator('.panel').filter({ has: page.getByRole('heading', { name: 'Operation details' }) });
  const submit = async () => {
    await page.getByRole('button', { name: 'Review operation' }).click();
    await page.getByRole('button', { name: 'Confirm operation' }).click();
  };
  execFileSync('docker', ['stop', provisioner], { stdio: 'ignore' });
  try {
    await page.goto('/nodes');
    await page.getByRole('button', { name: 'Add Node' }).click();
    await page.getByLabel('Regional group').selectOption(groupB);
    await page.getByRole('textbox', { name: 'Node ID' }).fill(node);
    await submit();
    await expect(details.getByText('Waiting for confirmation', { exact: true }).first()).toBeVisible({ timeout: 25000 });
  } finally {
    execFileSync('docker', ['start', provisioner], { stdio: 'ignore' });
  }
  const operationURL = new URL(page.url());
  execFileSync('docker', ['restart', backend], { stdio: 'ignore' });
  const address = execFileSync('docker', ['port', backend, '4080/tcp'], { encoding: 'utf8' }).trim();
  const origin = `http://${address}`;
  const resumedURL = new URL(operationURL.pathname + operationURL.search, origin);
  await expect.poll(async () => {
    try { return (await page.request.get(origin + '/healthz')).status(); } catch { return 0; }
  }, { timeout: 30_000 }).toBe(204);
  await page.goto(resumedURL.href);
  await page.getByRole('button', { name: 'Retry same operation' }).click();
  await expect(details.getByText('Completed', { exact: true }).first()).toBeVisible({ timeout: 70000 });
  expect(new URL(page.url()).searchParams.get('id')).toBe(operationURL.searchParams.get('id'));
  await page.goto(origin + '/containers');
  await expect(page.getByRole('button', { name: new RegExp(node+'$') })).toHaveCount(1);
  await page.goto(origin + '/nodes');
  const row = page.getByRole('row').filter({ has: page.getByRole('link', { name: node, exact: true }) });
  await row.getByRole('button', { name: 'Remove' }).click();
  await page.getByRole('checkbox', { name: /Remove the managed container/ }).check();
  await submit();
  await expect(details.getByText('Completed', { exact: true }).first()).toBeVisible({ timeout: 70000 });
});
