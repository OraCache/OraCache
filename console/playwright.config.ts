import { defineConfig } from '@playwright/test';

export default defineConfig({
  testDir: './e2e',
  outputDir: process.env.CONSOLE_TEST_PROJECT ? `test-results/${process.env.CONSOLE_TEST_PROJECT}` : 'test-results',
  timeout: 100_000,
  expect: { timeout: 12_000 },
  fullyParallel: false,
  workers: 1,
  use: {
    baseURL: process.env.CONSOLE_TEST_URL ?? 'http://127.0.0.1:4080',
    channel: process.env.CONSOLE_TEST_BROWSER,
    viewport: { width: 1366, height: 768 },
    trace: 'retain-on-failure',
    reducedMotion: 'reduce',
  },
});
