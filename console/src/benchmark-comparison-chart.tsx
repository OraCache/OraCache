import {networkEvidenceLabel} from './benchmark-network-evidence';
import {useState} from 'react';
import {axisLimit} from './benchmark-chart-utils';
import {comparisonNetworkChanges,comparisonSeries,type ComparisonMetric} from './benchmark-comparison';
import {experimentScenario,recordedTopologyKey} from './benchmark-repeatability';
import type {Run} from './benchmark';
import {useI18n} from './i18n';

export function ComparisonConditions({a,b}:{a:Run;b:Run}) {
  const {t}=useI18n();
  const changes=comparisonNetworkChanges(a,b,t);
  const aTop=recordedTopologyKey(a.topology),bTop=recordedTopologyKey(b.topology);
  const matching=!!aTop&&aTop===bTop;
  const confirmed=matching&&a.topology_status==='matched'&&b.topology_status==='matched';
  return <div className="comparison-conditions">
    <strong>{t('Recorded conditions','Зафиксированные условия')}</strong>
    <div>{confirmed?t('Matching boundary topology','Снимки топологии обоих прогонов совпадают'):matching?t('Initial topology matches; end not proven','Начальные снимки топологии совпадают; конец не подтверждён'):t('Topology differs or is unverified','Топология различается или не подтверждена')}</div>
    <small>A: {networkEvidenceLabel(a,t)} · B: {networkEvidenceLabel(b,t)}</small>
    {changes===undefined?<small>{t('WAN settings unavailable','Настройки WAN недоступны')}</small>:changes.length===0?<small>{t('No recorded RTT differences','Зафиксированные RTT одинаковы')}</small>:<ul>
      {changes.map(change=><li key={change.label}><span>{change.label}</span><b>A {change.a??'—'} · B {change.b??'—'} {t('ms RTT','мс RTT')}</b></li>)}
    </ul>}
  </div>;
}
export function ComparisonChart({a,b}:{a:Run;b:Run}) {
  const {t,locale}=useI18n();
  const [metric,setMetric]=useState<ComparisonMetric>('latency');
  const replication=experimentScenario(a)==='replication';
  const series=comparisonSeries(a,b,metric,t);
  const axis=axisLimit(Math.max(0,...series.rows.flatMap(row=>[row.a??0,row.b??0])));
  const format=(value:number|undefined)=>value===undefined?'—':value.toLocaleString(locale,{maximumFractionDigits:2});
  const short=(run:Run)=>'#'+(run.id?.slice(0,8)??'—');
  const metrics=[['latency',t('Latency','Задержка')],['throughput','HTTP RPS'],['sql','SQL SELECT']] as const;
  return <section className="comparison-chart" aria-label={t('Recorded A/B chart','График записанных A/B')}>
    <header><strong>{series.label}</strong>{!replication&&<div className="instrument-options" role="group" aria-label={t('Comparison metric','Метрика сравнения')}>
      {metrics.map(([id,label])=><button type="button" key={id} aria-pressed={metric===id} onClick={()=>setMetric(id)}>{label}</button>)}
    </div>}</header>
    <div className="comparison-chart-legend"><span><i data-series="a"/>A {short(a)}</span><span><i data-series="b"/>B {short(b)}</span><small>{t('Shared scale','Общая шкала')}: {format(0)}–{format(axis)} {series.unit}</small></div>
    {series.rows.map((row,index)=><div className="comparison-chart-row" key={row.label} data-row={index}>
      <strong>{row.label}</strong><div className="comparison-chart-pair">
        {(['a','b'] as const).map(key=><div key={key} className="comparison-chart-band" data-series={key}><span>{key.toUpperCase()}</span><div className="comparison-chart-track" aria-hidden="true">{row[key]!==undefined&&<i style={{width:100*row[key]!/axis+'%'}}/>}</div><b data-value={row[key]}>{format(row[key])}{row[key]!==undefined&&series.unit?' '+series.unit:''}</b></div>)}
      </div>
    </div>)}
    <p>{t('Actual absolute values; missing readings are shown as —.','Фактические абсолютные значения; отсутствующие замеры обозначены —.')}</p>
  </section>;
}
