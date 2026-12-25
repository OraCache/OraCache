import {Check, Circle, LoaderCircle} from 'lucide-react';
import type {Run, Result} from './benchmark';
import {modes, phaseLabel, type Phase} from './benchmark-chart-utils';
import {useI18n} from './i18n';

type Metric = 'read' | 'write' | 'select' | 'update';
type Slots = [number | undefined, number | undefined, number | undefined];

const finite = (n: number | undefined) => n !== undefined && Number.isFinite(n) && n >= 0 ? n : undefined;
function measure(r: Result | undefined, what: Metric) {
  if (!r) return undefined;
  if (what === 'select') return finite(r.pg_selects);
  if (what === 'update') return finite(r.pulse?.pg_updates);
  if (r.pulse) return r.pulse[what].success > 0 ? finite(r.pulse[what].p95_ms) : undefined;
  return what === 'read' && r.success > 0 ? finite(r.p95_ms) : undefined;
}

// Totals and percentiles are valid comparisons only for a complete, equally
// served trace on a stable topology. Raw observations remain visible otherwise.
export function phaseEvidenceComparable(run?: Run): boolean {
  if (run?.state !== 'done' || run.topology_status !== 'matched') return false;
  const rows = modes.map(m => run.results?.find(r => r.mode === m));
  if (rows.some(r => !r || r.errors || r.success !== r.requests || r.requests !== run.settings.requests || r.pg_selects !== r.db_selects || ['reset_or_eviction','counter_decreased','counter_inconsistent'].includes(r.pg_work_issue ?? ''))) return false;
  const counts = rows.map(r => [r?.pulse?.read.success ?? r?.success, r?.pulse?.write.success ?? 0]);
  return rows.every((r,i) => {
    const p = r?.pulse;
    return counts[i]![0] === counts[0]![0] && counts[i]![1] === counts[0]![1] &&
      (!p || (p.missing === 0 && p.read.errors+p.write.errors+p.read.late+p.write.late+p.read.capacity+p.write.capacity === 0));
  });
}

function Comparison({label, unit, values, showChange, help}: {
  label: string; unit?: string; values: Slots; showChange: boolean; help?: string;
}) {
  const {t,locale} = useI18n();
  const max = Math.max(0,...values.map(v => v ?? 0));
  const [direct,,warm] = values;
  const pct = !showChange || warm === undefined || !direct ? undefined : (warm-direct)/direct*100;
  const format = (n: number) => n.toLocaleString(locale,{maximumFractionDigits:unit?2:0});
  return <section className="phase-measure">
    <header><h4 title={help}>{label}</h4>{pct !== undefined &&
      <span className="phase-change" data-sign={Math.abs(pct)<0.05?'same':pct<0?'lower':'higher'} title={t('Warm cache vs direct database','Прогретый кэш относительно прямой БД')}>
        {Math.abs(pct)<0.05?'0':(pct<0?'−':'+')+Math.abs(pct).toLocaleString(locale,{maximumFractionDigits:1})}%</span>}
    </header>
    <dl>{modes.map((phase,i) => {
      const n = values[i];
      return <div key={phase} className={'phase-row phase-'+phase}>
        <dt>{phaseLabel(phase,t)}</dt>
        <dd><div className="phase-track" aria-hidden="true"><i style={{transform:'scaleX('+(n === undefined || !max ? 0 : n/max)+')'}}/></div>
          <b>{n === undefined?'—':format(n)}{n !== undefined&&unit&&<small> {unit}</small>}</b></dd>
      </div>;
    })}</dl>
  </section>;
}

export function PhaseEvidence({run,showWrite,showRead=true}: {run?: Run;showWrite:boolean;showRead?:boolean}) {
  const {t} = useI18n();
  const rows=modes.map(m=>run?.results?.find(r=>r.mode===m));
  const has=rows.some(Boolean);
  const completed=run?.state==='done' && rows.every(Boolean);
  const comparable=phaseEvidenceComparable(run);
  const values=(metric:Metric):Slots=>[measure(rows[0],metric),measure(rows[1],metric),measure(rows[2],metric)];
  const current=(m:Phase)=>run?.state==='running'&&run.phase===m;
  return <div className="phase-evidence">
    <ol className="phase-ribbon" aria-label={t('Test progress','Ход теста')}>{modes.map((m,i)=>{
      const state=rows[i]?'done':current(m)?'active':'waiting';
      const Icon=state==='done'?Check:state==='active'?LoaderCircle:Circle;
      const expected=run?.settings.requests??0;
      const observed=current(m)&&run?.live?.mode===m?run.live.completed:undefined;
      const pct=observed!==undefined&&expected>0?Math.min(100,100*observed/expected):undefined;
      return <li key={m} className={'phase-'+m} data-state={state} aria-current={current(m)?'step':undefined}>
        <Icon size={14} aria-hidden="true"/><span>{phaseLabel(m,t)}</span>
        {pct!==undefined&&<span className="phase-fill" role="progressbar" aria-label={phaseLabel(m,t)} aria-valuemin={0} aria-valuemax={expected} aria-valuenow={observed} title={observed+' / '+expected}><i style={{transform:'scaleX('+pct/100+')'}}/></span>}
        <span className="sr-only"> · {state==='done'?t('Measured','Замер получен'):state==='active'?t('In progress','Идёт замер'):t('Waiting','Ожидание')}</span>
      </li>;
    })}</ol>
    {has&&<div className="phase-comparisons">
      {showRead&&<Comparison label={t('Read latency · p95','Задержка чтения · p95')} help={t('95% of successful reads completed within this time','За это время завершились 95% успешных чтений')} unit={t('ms','мс')} values={values('read')} showChange={comparable}/>}
      {showWrite&&<Comparison label={t('Write latency · p95','Задержка записи · p95')} unit={t('ms','мс')} values={values('write')} showChange={comparable}/>}
      {showRead&&<Comparison label={t('Database reads','Чтений в БД')} values={values('select')} showChange={comparable}/>}
      {showWrite&&<Comparison label={t('Database writes','Записей в БД')} values={values('update')} showChange={comparable}/>}
    </div>}
    {completed&&<p className={'phase-basis'+(comparable?'':' note')}>{comparable?
      t('Change: warm cache vs direct database.','Изменение: прогретый кэш относительно прямой БД.'):
      t('Raw measurements only: equal workload and stable conditions were not confirmed.','Только замеры: равная нагрузка и неизменные условия не подтверждены.')}</p>}
  </div>;
}
