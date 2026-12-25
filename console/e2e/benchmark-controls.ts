import {expect, type Page} from '@playwright/test';

export async function openTechnicalReport(page:Page) {
  const drawer=page.locator('.cockpit-details-drawer');
  await expect(drawer).toBeAttached();
  if(await drawer.getAttribute('open')===null) await drawer.locator(':scope > summary').click();
  await expect(drawer).toHaveAttribute('open','');
}

export async function openAdvanced(page:Page) {
  const drawer=page.locator('.pulse-more');
  await expect(drawer).toBeAttached();
  if(await drawer.getAttribute('open')===null) await drawer.locator(':scope > summary').click();
  await expect(drawer).toHaveAttribute('open','');
}

export async function openNetwork(page:Page) {
  const network=page.locator('.benchmark-network');
  await expect(network).toBeAttached();
  // In the application comparison, the expanded topology is diagnostic; the
  // main board already contains the network. Replication shows its path inline.
  if(!await network.isVisible()) {
    await openTechnicalReport(page);
    const drawer=page.locator('.cockpit-details-drawer > details').filter({has:network});
    if(await drawer.getAttribute('open')===null) await drawer.locator(':scope > summary').click();
  }
  await expect(network).toBeVisible();
}

export async function selectBenchmarkMode(page:Page,mode:'read'|'stress'|'replication') {
  const chooser=page.getByRole('combobox',{name:/^(Test target|Что тестируем)$/});
  await chooser.selectOption(mode);
  await expect(page.locator('.benchmark-page')).toHaveAttribute('data-mode',mode);
}

export async function setManualConcurrency(page:Page) {
  await openAdvanced(page);
  const selector=page.locator('select[name="auto_concurrency"]');
  if(await selector.count()) await selector.selectOption('manual');
}
