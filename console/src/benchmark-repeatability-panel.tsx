import {networkEvidence} from './benchmark-network-evidence';
import { RecordSetDownloads } from './benchmark-report';
import { ChartNoAxesCombined, RotateCcw } from 'lucide-react';
import type { Run } from './benchmark';
import { axisLimit } from './benchmark-chart-utils';
import { experimentScenario, repeatedMetrics, repetitionCohort } from './benchmark-repeatability';
import { useI18n } from './i18n';
import { Table } from './ui';

export function RepeatabilityPanel({selected,history,select,prepare,canPrepare}:{selected:Run;history:readonly Run[];select:(id:string)=>void;prepare?:()=>void;canPrepare:boolean}) {
  const {t,locale}=useI18n();
  const cohort=repetitionCohort(selected,history),metrics=repeatedMetrics(cohort,t);
  const ceiling=axisLimit(Math.max(0,...metrics.map(m=>m.maximum)));
  const pct=(value:number)=>`${100*value/ceiling}%`;
  const format=(value:number)=>value.toLocaleString(locale,{maximumFractionDigits:2});
  const ms=t('ms','мс');
  const replica=experimentScenario(selected)==='replication';
  return <section className="repeatability-panel" aria-label={t('Repeatability of recorded experiments','Повторяемость замеров')}>
    <header className="repeatability-head"><div><h3><ChartNoAxesCombined size={17} aria-hidden="true"/>{t('Repeatability','Повторяемость')}</h3><span>{cohort.length>0?`${cohort.length} ${t('matching recorded runs','прогонов с одинаковыми условиями')}`:t('No verified matching configuration','Нет подтверждённого совпадения условий')}</span></div>
      {prepare&&<button type="button" className="button" onClick={prepare} disabled={!canPrepare}><RotateCcw size={15} aria-hidden="true"/>{t('Reuse settings','Повторить настройки')}</button>}
    </header>
    {metrics.length===0?<p className="repeatability-note">{t('Run the same experiment at least twice with identical recorded topology, network and workload for a descriptive comparison. Reusing settings prepares a draft; no test starts automatically.','Повторите эксперимент минимум дважды с теми же зафиксированными топологией, сетью и нагрузкой. Повтор настроек готовит черновик, не запускает тест автоматически.')}</p>:<>
      <div className="repeatability-plot">
        <div className="repeatability-plot-title"><strong>{replica?t('Recorded p95 · ACK / delivery','Записанный p95 · ACK / доставка'):t('Recorded HTTP p95','Записанный HTTP p95')}</strong><span>{t('Median and observed range','Медиана и наблюдаемый диапазон')} · {ms}</span></div>
        {metrics.map(m=><div key={m.key} className={`repeatability-row ${m.key}`}>
          <strong>{m.label}</strong><div className="repeatability-rail" aria-hidden="true">
            <i className="repeatability-range" style={{left:pct(m.minimum),width:pct(m.maximum-m.minimum)}}/>
            {m.samples.map(s=><i key={s.id} className="repeatability-observation" data-selected={s.id===selected.id} style={{left:pct(s.value)}}/>)}
            <i className="repeatability-median" style={{left:pct(m.median)}}/>
          </div><div className="repeatability-value"><b>{format(m.median)}</b><small>{format(m.minimum)}–{format(m.maximum)}</small></div>
        </div>)}
        <div className="repeatability-axis" aria-hidden="true"><div>{[0,1,2,3,4].map(tick=><span key={tick}>{format(tick*ceiling/4)}</span>)}</div></div>
      </div>
      <p className="repeatability-note">{t('Each dot is an observed run p95; the diamond is their median, not a pooled p95 or confidence interval.','Каждая точка — p95 отдельного прогона; ромб — их медиана, не объединённый p95 и не доверительный интервал.')} {cohort.length===2?t('Only two observations; prefer at least three.','Только два наблюдения; лучше не менее трёх.'):''} {t('Even identical recorded settings do not control background load or random cache placement.','Даже одинаковые зафиксированные настройки не контролируют фоновую нагрузку и случайное размещение ключей.')}</p>
      {(networkEvidence(selected)!=='verified'||selected.topology_status!=='matched')&&<p className="repeatability-note">{t('Historical condition match uses saved configuration; full WAN/topology boundary verification was not recorded.','Историческое совпадение условий основано на зафиксированных настройках; полные граничные проверки WAN/топологии не записаны.')}</p>}
      {selected.settings.requests<20&&<p className="repeatability-note amber">{t('Each p95 here is the observed maximum (fewer than 20 samples).','Каждый p95 здесь равен наблюдаемому максимуму (менее 20 наблюдений).')}</p>}
      <Table heads={[t('Run','Прогон'),...metrics.map(m=>m.label+' · p95 '+ms)]}>
        {cohort.map(run=><tr key={run.id}><th scope="row"><button className="repeatability-link" type="button" aria-current={run.id===selected.id?'true':undefined} onClick={()=>{if(run.id)select(run.id);}}>#{run.id?.slice(0,8)}</button></th>{metrics.map(m=><td key={m.key}>{format(m.samples.find(s=>s.id===run.id)!.value)}</td>)}</tr>)}
      </Table>
      <RecordSetDownloads kind="repeatability" runs={cohort}/>
    </>}
  </section>;
}
