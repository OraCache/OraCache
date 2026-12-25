import {Circle, LoaderCircle, Square, Triangle} from 'lucide-react';
import {useState} from 'react';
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

type Filter=Phase|'all';
function Change({values,allowed}:{values:Slots;allowed:boolean}){
  const {t,locale}=useI18n();
  const [direct,,warm]=values;
  if(!allowed||!direct||warm===undefined)return null;
  const pct=(warm-direct)/direct*100;
  const sign=Math.abs(pct)<0.05?'same':pct<0?'lower':'higher';
  return <span className="phase-change" data-sign={sign} title={t('Warm cache vs direct database','Прогретый кэш относительно прямой БД')}>{sign==='same'?'0':(pct<0?'−':'+')+Math.abs(pct).toLocaleString(locale,{maximumFractionDigits:1})}%</span>;
}

export function PhaseEvidence({run,showWrite,showRead=true,filter='all',setFilter}: {
  run?:Run;showWrite:boolean;showRead?:boolean;filter?:Filter;setFilter?:(v:Filter)=>void
}){
  const {t,locale}=useI18n();
  const [choice,choose]=useState<'read'|'write'>('read');
  const op=showRead&&showWrite?choice:showWrite?'write':'read';
  const rows=modes.map(m=>run?.results?.find(r=>r.mode===m));
  const finished=run?.state==='done'&&rows.every(Boolean);
  const comparable=phaseEvidenceComparable(run);
  const current=(m:Phase)=>run?.state==='running'&&run.phase===m;
  const values=(metric:Metric):Slots=>modes.map((phase,i)=>{
    const live=current(phase)&&run?.live?.mode===phase?run.live:undefined;
    if(!rows[i]&&live&&(metric==='read'||metric==='write')){
      const measured=live.pulse?.[metric];
      return measured?.success?finite(measured.p95_ms):undefined;
    }
    return measure(rows[i],metric);
  }) as Slots;
  const ms=t('ms','мс');
  const columns=[{key:op,label:op==='read'?t('Read latency · p95','Задержка чтения · p95'):t('Write latency · p95','Задержка записи · p95'),values:values(op),unit:ms},
    {key:'sql',label:op==='read'?t('Database reads','Чтений в БД'):t('Database writes','Записей в БД'),values:values(op==='read'?'select':'update'),unit:''}];
  return <div className="phase-evidence">
    {showRead&&showWrite&&<div className="phase-op" role="group" aria-label={t('Compare operation','Сравнить операцию')}>{(['read','write'] as const).map(x=><button type="button" key={x} aria-pressed={x===op} onClick={()=>choose(x)}>{x==='read'?t('Read','Чтение'):t('Write','Запись')}</button>)}</div>}
    <table className="phase-grid"><caption className="sr-only">{t('Compare measured phases. Select a row to filter the charts.','Сравнение этапов. Нажмите название этапа, чтобы отфильтровать графики.')}</caption>
      <thead><tr><th scope="col"><button type="button" aria-pressed={filter==='all'} className="phase-all" onClick={()=>setFilter?.('all')} title={t('Show all phases in charts','Показать на графиках все этапы')}>{t('All stages','Все этапы')}</button></th>
        {columns.map(col=><th key={col.key} scope="col"><span title={col.unit?t('95% of successful responses completed within this time','За это время завершились 95% успешных ответов'):undefined}>{col.label}</span><Change values={col.values} allowed={comparable}/></th>)}</tr></thead>
      <tbody>{modes.map((phase,i)=>{
        const active=current(phase), Icon=active?LoaderCircle:phase==='direct'?Circle:phase==='cold'?Square:Triangle;
        const expected=run?.settings.requests??0;
        const seen=active&&run?.live?.mode===phase?run.live.completed:undefined;
        const pct=seen!==undefined&&expected>0?Math.min(1,seen/expected):undefined;
        return <tr className={'phase-row phase-'+phase} key={phase} data-active={active}>
          <th scope="row"><button type="button" aria-pressed={filter===phase} aria-current={active?'step':undefined} title={t('Filter charts','Фильтровать графики')+': '+phaseLabel(phase,t)} onClick={()=>setFilter?.(phase)}><Icon size={12} aria-hidden="true"/>{phaseLabel(phase,t)}</button>
          {pct!==undefined&&<span className="phase-fill" role="progressbar" aria-label={phaseLabel(phase,t)} aria-valuemin={0} aria-valuemax={expected} aria-valuenow={seen} title={seen+' / '+expected}><i style={{transform:'scaleX('+pct+')'}}/></span>}</th>
          {columns.map(col=>{const n=col.values[i],max=Math.max(0,...col.values.map(v=>v??0));
            return <td key={col.key}><span className="phase-cell"><span className="phase-track" aria-hidden="true"><i style={{transform:'scaleX('+(n===undefined||max===0?0:n/max)+')'}}/></span><b>{n===undefined?'—':n.toLocaleString(locale,{maximumFractionDigits:col.unit?2:0})}{n!==undefined&&col.unit&&<small> {col.unit}</small>}</b></span></td>;
          })}</tr>;
      })}</tbody></table>
    {finished&&<p className={'phase-basis'+(comparable?'':' note')}>{comparable?
      t('Change: warm cache vs direct database.','Изменение: прогретый кэш относительно прямой БД.'):
      t('Raw measurements only: equal workload and stable conditions were not confirmed.','Только замеры: равная нагрузка и неизменные условия не подтверждены.')}</p>}
  </div>;
}
