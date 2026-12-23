import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import { BenchmarkPage, BenchmarkResults, resultWarnings } from './benchmark';
import type { Result } from './benchmark';
const direct: Result = { mode: 'direct', requests: 100, success: 100, errors: 0, duration_ms: 1000, rps: 100, p50_ms: 2, p95_ms: 3, p99_ms: 4, db_selects: 100, pg_selects: 100, hits: 0, misses: 0, hit_rate: 0 };
const warm: Result = { ...direct, mode: 'warm', p95_ms: 4, db_selects: 0, pg_selects: 0, hits: 100, hit_rate: 1 };
describe('cache benchmark', () => {
  it('renders actual database savings without promising faster latency', () => {
    const html = renderToStaticMarkup(<BenchmarkResults results={[direct, warm]} />);
    expect(html).toContain('100.0%');
    expect(html).toContain('Warm cache was not faster');
    expect(html).toContain('PostgreSQL SELECTs');
    expect(html).toContain('Cold cache');
  });
  it('surfaces incomplete measurements and database counter mismatch', () => {
    const warnings = resultWarnings([{ ...warm, pg_selects: 3, success: 90, errors: 10 }]);
    expect(warnings).toHaveLength(2);
    expect(warnings[0]).toContain('failed');
    expect(warnings[1]).toContain('differs');
  });
  it('does not make claims before any recorded phase', () => {
    const html = renderToStaticMarkup(<BenchmarkResults results={[]} />);
    expect(html).toContain('No completed phases');
    expect(html).not.toContain('fewer PostgreSQL SELECTs');
  });
});

it('offers the two real workload views, including basic profile for single index reads', () => {
  const html = renderToStaticMarkup(<BenchmarkPage config={{ benchmark_enabled: true, profile: 'demo', regions: [], grafana: '', version: 'test', write_enabled: false, docker_writes: false, image: '', network: '' }} />);
  expect(html).toContain('Profile overview');
  expect(html).toContain('Basic profile');
  expect(html).toContain('without artificial delays');
});
