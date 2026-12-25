import {completeEvidence} from './benchmark-repeatability';
import {consistentPhaseCounters} from './benchmark-accounting';
import {expectedOffers,isTimed} from './benchmark-duration';
import { RawRunDownload } from './benchmark-export-controls';
import type { Result, Run } from './benchmark';
import { Empty, Problem, Table } from './ui';
import { useI18n, type Translate } from './i18n';
import { phaseLabel } from './benchmark-chart-utils';
import { pgWorkIssueText } from './benchmark-pgwork';
const english: Translate = (en) => en;

const phases = [
  { mode: 'direct', number: '01' },
  { mode: 'cold', number: '02' },
  { mode: 'warm', number: '03' },
] as const;
const format = (locale: string) => (n: number, precision = 0) => n.toLocaleString(locale, { maximumFractionDigits: precision, minimumFractionDigits: precision });
const qps = (r: Result) => r.duration_ms > 0 ? r.pg_selects * 1000 / r.duration_ms : 0;
export function resultWarnings(results: Result[], t: Translate = english, relative=true): string[] {
  const warnings: string[] = [];
  if (results.some(r => r.errors > 0)) warnings.push(t('Some requests failed or returned mismatching data. Latency percentiles cover successful requests only.', 'Часть запросов завершилась ошибкой или вернула несовпадающие данные. Перцентили задержки рассчитаны только по успешным запросам.'));
  if (results.some(r => r.pulse?.accounting?!consistentPhaseCounters(r):r.db_selects !== r.pg_selects)) warnings.push(t('Application SELECT count differs from PostgreSQL observations. Other database traffic or measurement errors may affect this run.', 'Число SELECT в приложении отличается от наблюдений PostgreSQL. На результаты могли повлиять другие обращения к БД или ошибки измерения.'));
  const direct = results.find(r => r.mode === 'direct');
  const warm = results.find(r => r.mode === 'warm');
  if(warm&&warm.misses>0)warnings.push(t('The warm replay still had cache misses. Identical key order does not guarantee retention; check the measured hit rate, TTL and capacity.','В прогретом этапе остались промахи. Повтор того же порядка ключей не гарантирует их сохранность; смотрите фактическую долю HIT, TTL и ёмкость кэша.'));
  if (relative && direct && warm && direct.success && warm.success && warm.p95_ms >= direct.p95_ms)
    warnings.push(t('Warm cache was not faster at p95 in this run. Local indexed PostgreSQL reads may be faster than a distributed Raft read; compare database load separately.', 'Прогретый кэш не быстрее по p95 в этом прогоне. Чтение по индексу в локальном PostgreSQL может быть быстрее распределённого чтения Raft; сравнивайте нагрузку на БД отдельно.'));
  return warnings;
}
// Keep exact measurements available without making eleven table rows the headline.
export function BenchmarkResults({results,run}:{results:Result[];run?:Run}) {
  const {t,locale}=useI18n();
  const fmt=format(locale);
  const rate=(r:Result)=>r.mode==='direct'?'—':`${fmt(r.hit_rate*100,1)}%`;
  const hasPG=results.some(r=>r.pg_work||r.pg_work_issue);
  const pg=(r:Result,field:'execution_ms'|'shared_blks_hit'|'shared_blks_read'|'rows'|'temp_blks_read'|'temp_blks_written')=>r.pg_work?fmt(r.pg_work[field],field==='execution_ms'?3:0):'—';
  const workRows:readonly (readonly [string,(r:Result)=>string])[]=hasPG?[
    [t('PG SELECT execution (total ms)','Выполнение SELECT (мс всего)'),r=>pg(r,'execution_ms')],
    [t('PG shared buffer hits','Попадания в shared buffers'),r=>pg(r,'shared_blks_hit')],
    [t('PG shared buffer reads','Чтения shared buffers'),r=>pg(r,'shared_blks_read')],
    [t('PG rows returned','Строки, возвращённые SQL'),r=>pg(r,'rows')],
    [t('PG temp blocks read','Прочитано temp blocks'),r=>pg(r,'temp_blks_read')],
    [t('PG temp blocks written','Записано temp blocks'),r=>pg(r,'temp_blks_written')],
    [t('PG work counter status','Статус счётчиков работы БД'),r=>r.pg_work_issue?pgWorkIssueText(r.pg_work_issue,t):r.pg_work?t('Observed','Измерено'):'—'],
  ]:[];
  return <section className="bench-record">
    {resultWarnings(results,t,!run||completeEvidence(run)).map(warning=><Problem key={warning}>{warning}</Problem>)}
    <details className="bench-disclosure"><summary><span>{t('Measured results','Результаты измерений')}</span><small>{t('Exact values','Точные значения')} · {results.length} / 3</small></summary>
      {!results.length ? <Empty>{t('No completed phases yet.', 'Пока нет завершённых этапов.')}</Empty> : <div className="benchmark-result-body">
        <Table heads={[t('Metric','Метрика'), ...phases.map(p => p.number + ' · ' + phaseLabel(p.mode, t))]}>
          {([
            [t('Successful / total', 'Успешные / всего'), (r: Result) => `${fmt(r.success)} / ${fmt(run&&isTimed(run.settings)?expectedOffers(run.settings)??r.requests:r.requests)}`],
            [t('HTTP p50 (ms)', 'HTTP p50 (мс)'), (r: Result) => r.success ? fmt(r.p50_ms, 2) : '—'],
            [t('HTTP p95 (ms)', 'HTTP p95 (мс)'), (r: Result) => r.success ? fmt(r.p95_ms, 2) : '—'],
            [t('HTTP p99 (ms)', 'HTTP p99 (мс)'), (r: Result) => r.success ? fmt(r.p99_ms, 2) : '—'],
            [t('Actual offered interval (ms)', 'Фактическое время подачи (мс)'), (r:Result)=>r.pulse?.offered_ms===undefined?'—':fmt(r.pulse.offered_ms,2)],
            [t('Phase duration (ms)', 'Длительность этапа (мс)'), (r: Result) => fmt(r.duration_ms, 2)],
            [t('Actual requests/s', 'Фактических запросов/с'), (r: Result) => fmt(r.rps, 1)],
            [t('PostgreSQL SELECTs', 'SELECT в PostgreSQL'), (r: Result) => fmt(r.pg_selects)],
            [results.some(r=>r.pulse?.accounting)?t('App SELECT attempts','Попытки SELECT приложения'):t('App SELECTs', 'SELECT приложения'), (r: Result) => fmt(r.db_selects)],
            [t('PostgreSQL SELECTs/s', 'SELECT в PostgreSQL/с'), (r: Result) => fmt(qps(r), 1)],
            ...workRows,
            [t('Cache hit rate', 'Доля попаданий в кэш'), rate],
            [t('Cache hits / misses', 'Попадания / промахи'), (r: Result) => r.mode === 'direct' ? '—' : `${fmt(r.hits)} / ${fmt(r.misses)}`],
            [t('Errors / mismatches', 'Ошибки / расхождения'), (r: Result) => fmt(r.errors)],
          ] as const).map(([label, display]) => <tr key={label}><th scope="row">{label}</th>
            {phases.map(p => { const r = results.find(r => r.mode === p.mode); return <td key={p.mode} className="mono">{r ? display(r) : '—'}</td>; })}
          </tr>)}
        </Table>
        <p className="benchmark-note">{t("Full HTTP response latency, measured by the load generator. PostgreSQL counts come from pg_stat_statements; application counts provide an independent check. Lower latency and SELECT rate are better.", "Задержка полного HTTP-ответа измеряется генератором нагрузки. Число SELECT — из pg_stat_statements; счётчик приложения даёт независимую проверку. Меньшая задержка и частота SELECT предпочтительнее.")}</p>
      </div>}
      {run && <div className="bench-export"><RawRunDownload run={run}/></div>}
    </details>
  </section>;
}
