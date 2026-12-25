import { Database } from 'lucide-react';
import type { Result } from './benchmark';
import { axisLimit, modes, phaseLabel } from './benchmark-chart-utils';
import { useI18n, type Translate } from './i18n';

export interface PGWork {
  readonly execution_ms:number;
  readonly shared_blks_hit:number;
  readonly shared_blks_read:number;
  readonly rows:number;
  readonly temp_blks_read:number;
  readonly temp_blks_written:number;
}
type WorkMetric='execution'|'buffers';
export function pgWorkValue(result:Result|undefined,metric:WorkMetric):number|undefined {
  const work=result?.pg_work;
  if(!result||!work||result.pg_work_issue||result.errors||!result.success||result.success!==result.requests||result.db_selects!==result.pg_selects)return undefined;
  const raw=metric==='execution'?work.execution_ms:work.shared_blks_hit+work.shared_blks_read;
  return Number.isFinite(raw)&&raw>=0?100*raw/result.success:undefined;
}
export function pgWorkIssueText(issue:string,t:Translate):string {
  return ({
    incomplete:t('Incomplete PostgreSQL counters','Неполные счётчики PostgreSQL'),
    reset_or_eviction:t('Statistics reset or statement eviction','Сброс статистики или вытеснение записи'),
    counter_decreased:t('A cumulative counter decreased','Накопительный счётчик уменьшился'),
    counter_inconsistent:t('Work counters disagree with SQL calls','Работа БД не совпала с числом вызовов SQL'),
  } as Record<string,string>)[issue]??issue;
}
function WorkChart({metric,results}:{metric:WorkMetric;results:readonly Result[]}) {
  const {t,locale}=useI18n();
  const values=modes.map(mode=>pgWorkValue(results.find(r=>r.mode===mode),metric));
  const ceiling=axisLimit(Math.max(0,...values.map(v=>v??0)));
  const unit=metric==='execution'?t('ms / 100','мс / 100'):t('blocks / 100','блоков / 100');
  const label=metric==='execution'?t('Profile SELECT execution time','Время SELECT профилей'):t('Shared buffer accesses','Обращения к shared buffers');
  const format=(value:number)=>value.toLocaleString(locale,{maximumFractionDigits:2});
  return <section className="pg-work-chart" aria-label={label}>
    <header><h4>{label}</h4><small>{unit}</small></header>
    {modes.map((mode,index)=>{
      const value=values[index];
      const result=results.find(r=>r.mode===mode);
      const raw=result?.pg_work;
      const total=raw?(metric==='execution'?format(raw.execution_ms)+' '+t('ms total','мс всего'):format(raw.shared_blks_hit)+' '+t('hits','попаданий')+' + '+format(raw.shared_blks_read)+' '+t('reads','чтений')):undefined;
      return <div key={mode} className={`pg-work-row ${mode}`} data-measured={value!==undefined}><strong>{phaseLabel(mode,t)}</strong><div className="pg-work-rail" aria-hidden="true">{value!==undefined&&<i style={{transform:`scaleX(${Math.min(1,value/ceiling)})`}}/>}</div><b title={total}>{value===undefined?'—':format(value)}</b></div>;
    })}
    <div className="pg-work-axis" aria-hidden="true"><div><span>0</span><span>{format(ceiling)}</span></div></div>
  </section>;
}

/** Additional phase-boundary PostgreSQL evidence, not a live CPU/IO chart. */
export function PGWorkPanel({results}:{results:readonly Result[]}) {
  const {t}=useI18n();
  const hasWork=results.some(r=>r.pg_work||r.pg_work_issue);
  if(!hasWork)return null;
  const issues=results.filter(r=>r.pg_work_issue);
  return <section className="pg-work-panel" aria-label={t('PostgreSQL statement workload','Работа PostgreSQL')}>
    <header><div><h3><Database size={16} aria-hidden="true"/>{t('PostgreSQL statement workload','Работа PostgreSQL')}</h3><p>{t('Profile SELECT only, per 100 successful HTTP responses; sampled at phase boundaries.','Только SELECT профилей, на 100 успешных HTTP-ответов; измерено на границах этапов.')}</p></div><small>pg_stat_statements</small></header>
    <div className="pg-work-grid"><WorkChart metric="execution" results={results}/><WorkChart metric="buffers" results={results}/></div>
    {!!issues.length&&<p className="pg-work-issues" role="status">{issues.map(r=>`${phaseLabel(r.mode,t)}: ${pgWorkIssueText(r.pg_work_issue??'',t)}`).join(' · ')}</p>}
    <p className="plot-caption">{t('Execution time sums profile SELECT only, not UPDATE, CPU or HTTP latency. Buffer accesses cover the same SELECT queries, not physical disk reads.','Время — сумма выполнения SELECT профилей, не UPDATE, CPU и не HTTP-задержка. Буферы относятся к тем же SELECT, не к физическим чтениям с диска.')}</p>
  </section>;
}
