import {Circle, LoaderCircle, Square, Triangle} from 'lucide-react';
import {useId,useState} from 'react';
import type {Run, Result} from './benchmark';
import {modes, phaseLabel, type Phase} from './benchmark-chart-utils';
import {useI18n,type Translate} from './i18n';
import {readComparisonConstraint,type ReadComparisonConstraint} from './benchmark-repeatability';
import {expectedOffers,isTimed,isMaximum} from './benchmark-duration';

type Metric = 'read' | 'write' | 'select' | 'update';
type Slots = [number | undefined, number | undefined, number | undefined];

const finite = (n: number | undefined) => n !== undefined && Number.isFinite(n) && n >= 0 ? n : undefined;
function measure(r: Result | undefined, what: Metric, maximum=false) {
  if (!r) return undefined;
  if (what === 'select'||what==='update') {const p=r.pulse,value=finite(what==='select'?r.pg_selects:p?.pg_updates);if(!maximum)return value;const success=what==='select'?p?.read.success:p?.write.success;const matched=what==='select'?r.db_selects===r.pg_selects&&p?.ops.select===r.pg_selects:p?.ops.update===p?.pg_updates;return value!==undefined&&success&&p?.missing===0&&matched?value*100/success:undefined;}
  if (r.pulse) return r.pulse[what].success > 0 ? finite(r.pulse[what].p95_ms) : undefined;
  return what === 'read' && r.success > 0 ? finite(r.p95_ms) : undefined;
}

export function phaseEvidenceComparable(run?:Run){return readComparisonConstraint(run)===undefined}
function comparisonNote(c:ReadComparisonConstraint,t:Translate){
  switch(c){
    case 'maximum':return t('Maximum load serves different request counts. SQL is per 100 successful operations; p95 is an estimated upper bound. No matched percentage.','При максимуме число запросов различается. SQL — на 100 успешных операций; p95 — оценка верхней границы. Без процентов сравнения.');
    case 'topology':return t('No percentage: unchanged topology was not confirmed.','Без процентов: не подтверждено, что топология не менялась.');
    case 'network':return t('No percentage: the configured network conditions were not verified.','Без процентов: не подтверждены условия сети.');
    case 'errors':return t('No percentage: some requests failed.','Без процентов: часть запросов завершилась ошибкой.');
    case 'skips':return t('No percentage: the generator skipped requests.','Без процентов: нагрузчик пропустил часть запросов.');
    case 'counters':return t('No percentage: operation counters disagree or are incomplete.','Без процентов: счётчики операций не совпали или неполны.');
    case 'workload':return t('No percentage: stages served different workloads.','Без процентов: этапы обработали разную нагрузку.');
    case 'incomplete':return t('No percentage: the experiment is incomplete.','Без процентов: эксперимент не завершён.');
  }
}

type Filter=Phase|'all';
function Change({values,allowed,latency}:{values:Slots;allowed:boolean;latency:boolean}){
  const {t,locale}=useI18n();
  const [direct,,warm]=values;
  if(!allowed||!direct||warm===undefined)return null;
  const pct=(warm-direct)/direct*100;
  const sign=pct===0?'same':pct<0?'lower':'higher';
  const percent=(Math.abs(pct)<.1?'<'+(.1).toLocaleString(locale):Math.abs(pct).toLocaleString(locale,{maximumFractionDigits:1}))+'%';
  const word=latency?(pct<0?t('shorter','короче'):t('longer','дольше')):(pct<0?t('fewer','меньше'):t('more','больше'));
  return <span className="phase-change" data-sign={sign} title={t('Warm cache vs direct database','Прогретый кэш относительно прямой БД')}>{sign==='same'?t('no change','без изменений'):locale.startsWith('ru')?`на ${percent} ${word}`:`${percent} ${word}`}</span>;
}

export function PhaseEvidence({run,showWrite,showRead=true,filter='all',setFilter}: {
  run?:Run;showWrite:boolean;showRead?:boolean;filter?:Filter;setFilter?:(v:Filter)=>void
}){
  const {t,locale}=useI18n();
  const [choice,choose]=useState<'read'|'write'>('read');
  const tableID=useId();
  const op=showRead&&showWrite?choice:showWrite?'write':'read';
  const rows=modes.map(m=>run?.results?.find(r=>r.mode===m));
  const finished=run?.state==='done'&&rows.every(Boolean);
  const reason=readComparisonConstraint(run),comparable=!reason,maximum=!!run&&isMaximum(run.settings);
  const current=(m:Phase)=>run?.state==='running'&&run.phase===m;
  const values=(metric:Metric):Slots=>modes.map((phase,i)=>{
    const live=current(phase)&&run?.live?.mode===phase?run.live:undefined;
    if(!rows[i]&&live&&(metric==='read'||metric==='write')){
      const measured=live.pulse?.[metric];
      return measured?.success?finite(measured.p95_ms):undefined;
    }
    return measure(rows[i],metric,maximum);
  }) as Slots;
  const ms=t('ms','мс');
  const columns=[{key:op,label:(op==='read'?t('Read latency · p95','Задержка чтения · p95'):t('Write latency · p95','Задержка записи · p95'))+(maximum?' ≈':''),short:maximum?'≈p95':'p95',values:values(op),unit:ms},
    {key:'sql',label:maximum?(op==='read'?t('DB reads / 100 successful','Чтений БД / 100 успешных'):t('DB writes / 100 successful','Записей БД / 100 успешных')):op==='read'?t('Database reads','Чтений в БД'):t('Database writes','Записей в БД'),short:maximum?t('SQL / 100','SQL / 100'):op==='read'?t('DB reads','Чтений в БД'):t('DB writes','Записей в БД'),values:values(op==='read'?'select':'update'),unit:''}];
  return <div className="phase-evidence">
    {showRead&&showWrite&&<div className="phase-op" role="group" aria-label={t('Compare operation','Сравнить операцию')}>{(['read','write'] as const).map(x=><button type="button" key={x} aria-pressed={x===op} onClick={()=>choose(x)}>{x==='read'?t('Read','Чтение'):t('Write','Запись')}</button>)}</div>}
    <table className="phase-grid" role="table"><caption className="sr-only">{t('Compare measured phases. Select a row to filter the charts.','Сравнение этапов. Нажмите название этапа, чтобы отфильтровать графики.')}</caption>
      <thead role="rowgroup"><tr role="row"><th scope="col" role="columnheader"><button type="button" aria-pressed={filter==='all'} className="phase-all" onClick={()=>setFilter?.('all')} title={t('Show all phases in charts','Показать на графиках все этапы')}>{t('All stages','Все этапы')}</button></th>
        {columns.map(col=><th key={col.key} scope="col" role="columnheader" id={`${tableID}-${col.key}`}><span className="phase-header-label" title={col.unit?t('95% of successful responses completed within this time','За это время завершились 95% успешных ответов'):undefined}>{col.label}</span><Change values={col.values} allowed={comparable} latency={!!col.unit}/></th>)}</tr></thead>
      <tbody role="rowgroup">{modes.map((phase,i)=>{
        const active=current(phase), Icon=active?LoaderCircle:phase==='direct'?Circle:phase==='cold'?Square:Triangle;
        const expected=run?(maximum?run.settings.pulse!.duration_sec!*1000:expectedOffers(run.settings)??0):0;
        const timed=!!run&&isTimed(run.settings);
        const row=rows[i],live=active&&run?.live?.mode===phase?run.live:undefined;
        const sample=row?.pulse??live?.pulse;
        const scheduled=sample?.read.scheduled!==undefined&&sample.write.scheduled!==undefined?sample.read.scheduled+sample.write.scheduled:undefined;
        const seen=active?(maximum?sample?.offered_ms:timed?scheduled??live?.completed:live?.completed):undefined;
        const elapsed=row?.duration_ms??live?.elapsed_ms,offered=sample?.offered_ms;
        const pct=seen!==undefined&&expected>0?Math.min(1,seen/expected):undefined;
        return <tr className={'phase-row phase-'+phase} key={phase} data-active={active} role="row">
          <th scope="row" role="rowheader" id={`${tableID}-${phase}`}><button type="button" aria-pressed={filter===phase} aria-current={active?'step':undefined} title={t('Filter charts','Фильтровать графики')+': '+phaseLabel(phase,t)} onClick={()=>setFilter?.(phase)}><Icon size={12} aria-hidden="true"/>{phaseLabel(phase,t)}</button>
          {pct!==undefined&&<span className="phase-fill" role="progressbar" aria-label={phaseLabel(phase,t)} aria-valuemin={0} aria-valuemax={expected} aria-valuenow={Math.min(expected,seen!)} aria-valuetext={maximum?(seen!/1000).toLocaleString(locale,{maximumFractionDigits:1})+' / '+(expected/1000)+' '+t('s offered','с подачи'):seen+' / '+expected+' '+(timed?t('scheduled offers','подач по расписанию'):t('completed','завершено'))} title={maximum?(seen!/1000).toLocaleString(locale,{maximumFractionDigits:1})+' / '+(expected/1000)+' '+t('s','с'):seen+' / '+expected}><i style={{transform:'scaleX('+pct+')'}}/></span>}{timed&&elapsed!==undefined&&<small className="phase-duration" title={t('Measured time includes waiting for sent responses, excludes preparation and verification.','Измеренное время включает завершение отправленных запросов, без подготовки и проверки.')}>{offered!==undefined?`${(offered/1000).toLocaleString(locale,{maximumFractionDigits:1})} ${t('s offered','с подачи')} · `:''}{(elapsed/1000).toLocaleString(locale,{maximumFractionDigits:1})} {t('s measured','с замера')}</small>}</th>
          {columns.map(col=>{const n=col.values[i],max=Math.max(0,...col.values.map(v=>v??0));
            return <td key={col.key} role="cell" headers={`${tableID}-${phase} ${tableID}-${col.key}`}><span className="phase-cell"><span className="phase-narrow-label" aria-hidden="true">{col.short}</span><span className="phase-track" aria-hidden="true"><i style={{transform:'scaleX('+(n===undefined||max===0?0:n/max)+')'}}/></span><b>{n===undefined?'—':n.toLocaleString(locale,{maximumFractionDigits:col.unit||maximum?2:0})}{n!==undefined&&col.unit&&<small> {col.unit}</small>}</b></span></td>;
          })}</tr>;
      })}</tbody></table>
    {finished&&<p className={'phase-basis'+(comparable?'':' note')}>{comparable?
      t('Change: warm cache vs direct database.','Изменение: прогретый кэш относительно прямой БД.'):
      comparisonNote(reason!,t)}</p>}
  </div>;
}
