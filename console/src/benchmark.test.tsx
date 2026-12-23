import { I18nProvider } from './i18n';
import { renderToStaticMarkup } from 'react-dom/server';
import { describe, expect, it } from 'vitest';
import { BenchmarkMonitor, BenchmarkPage, BenchmarkResults, resultWarnings, localNetwork, networkPresets, selectedPreset, validNetwork, NetworkDiagram } from './benchmark';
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

it('localizes result labels and warnings in Russian without altering the data', () => {
  const html = renderToStaticMarkup(<I18nProvider initialLang="ru"><BenchmarkResults results={[direct, warm]} /></I18nProvider>);
  expect(html).toContain('Результаты измерений');
  expect(html).toContain('Прогретый кэш не быстрее');
  expect(html).toContain('100,0%');
  expect(html).not.toContain('Measured results');
});
const settings = { requests: 100, concurrency: 8, rps: 200, seed: 42, view: 'overview' as const };
it('does not present warmup progress as observed latency or throughput', () => {
  const html = renderToStaticMarkup(<BenchmarkMonitor run={{ state: 'running', phase: 'warming_db', settings, completed: 8, total: 330, results: [] }} />);
  expect(html).toContain('Preparing database');
  expect(html).toContain('No latency measured yet');
  expect(html).not.toContain('benchmark-needle');
  expect(html).not.toContain('LIVE MEASUREMENT');
});
it('shows only observed live metrics and an animated needle, with final results taken from the last measured phase', () => {
  const html = renderToStaticMarkup(<BenchmarkMonitor run={{ state: 'running', phase: 'direct', settings, completed: 40, total: 330, results: [], live: { mode:'direct', completed: 10, success: 10, errors: 0, elapsed_ms: 100, rps: 100, p95_ms: 2.45 } }} />);
  expect(html).toContain('LIVE MEASUREMENT');
  expect(html).toContain('100.0');
  expect(html).toContain('2.45 ms');
  expect(html).toContain('benchmark-needle');
  const final = renderToStaticMarkup(<BenchmarkMonitor run={{ state: 'done', phase: 'done', settings, completed: 330, total: 330, results: [direct, warm] }} />);
  expect(final).toContain('Final measurement');
  expect(final).toContain('4.00 ms');
});

it('matches only exact presets and rejects fractional or out of bounds RTT', () => {
  expect(selectedPreset(networkPresets.remote_db)).toBe('remote_db');
  expect(selectedPreset({...localNetwork, db_rtt_ms: 23})).toBe('custom');
  expect(validNetwork({...localNetwork, client_rtt_ms:201})).toBe(false);
  expect(validNetwork({...localNetwork, client_rtt_ms:0.5})).toBe(false);
});
it('does not illuminate unobserved database/cache paths or show flow while idle', () => {
  const idle=renderToStaticMarkup(<NetworkDiagram network={localNetwork} change={()=>undefined}/>);
  expect(idle).not.toContain('benchmark-packet');
  const run={state:'running' as const, phase:'warm', settings, completed:100,total:330,results:[],live:{mode:'warm' as const,completed:10,success:10,errors:0,elapsed_ms:100,rps:100,p95_ms:1,hits:10,misses:0,db_selects:0}};
  const measured=renderToStaticMarkup(<NetworkDiagram network={localNetwork} change={()=>undefined} run={run}/>);
  expect(measured).toContain('traffic" data-link="client_rtt_ms"');
  expect(measured).toContain('traffic" data-link="cache_rtt_ms"');
  expect(measured).not.toContain('traffic" data-link="db_rtt_ms"');
  const directMeasured=renderToStaticMarkup(<NetworkDiagram network={localNetwork} change={()=>undefined} run={{...run,phase:'direct',live:{...run.live,mode:'direct',hits:0,db_selects:10}}}/>);
  expect(directMeasured).not.toContain('traffic" data-link="cache_rtt_ms"');
  expect(directMeasured).toContain('traffic" data-link="db_rtt_ms"');
});
