import { useEffect, useId, useRef, useState } from 'react';
import { ChartNoAxesCombined } from 'lucide-react';
import type { Result } from './benchmark';
import { useI18n } from './i18n';
import { modes, phaseLabel } from './benchmark-chart-utils';
import { defaultLatencyThreshold, latencyBounds, thresholdPercent, validLatencyDistribution, type LatencyDistribution } from './benchmark-latency';
import { Table } from './ui';

const width=720,height=204,left=40,right=32,top=12,bottom=35;
const x=(i:number)=>left+i*(width-left-right)/(latencyBounds.length-1);
const y=(percent:number)=>top+(100-percent)*(height-top-bottom)/100;
function step(d:LatencyDistribution):string {
  return d.buckets.map((bucket,i)=>{
    const p=y(100*bucket.cumulative/d.sample_count);
    return i===0?`M ${x(i)} ${p}`:`H ${x(i)} V ${p}`;
  }).join(' ');
}

/** Exact threshold shares of completed, successful HTTP samples. The horizontal
 * lines between measured boundaries are lower bounds, not interpolated values. */
export function LatencyDistributionPanel({results}:{results:readonly Result[]}) {
  const {t,locale}=useI18n();
  const id=useId();
  const [selected,setSelected]=useState(defaultLatencyThreshold);
  const scroller=useRef<HTMLDivElement>(null);
  useEffect(()=>{
    const el=scroller.current;
    const svg=el?.querySelector('svg');
    if(!el||!svg)return;
    const reveal=()=>{
      const cursor=x(selected)*svg.getBoundingClientRect().width/width;
      if(cursor<el.scrollLeft+18)el.scrollLeft=Math.max(0,cursor-18);
      else if(cursor>el.scrollLeft+el.clientWidth-18)el.scrollLeft=cursor-el.clientWidth+18;
    };
    const observer=new ResizeObserver(reveal);
    observer.observe(el);
    reveal();
    return ()=>observer.disconnect();
  },[selected,results.length]);

  const rows=modes.map(mode=>({mode,d:validLatencyDistribution(results.find(r=>r.mode===mode))}));
  const hasData=rows.some(r=>r.d!==undefined);
  const fmt=(n:number,digits=2)=>n.toLocaleString(locale,{maximumFractionDigits:digits});
  if(!hasData)return results.some(r=>r.latency_distribution)?<p className="distribution-unavailable" role="status">{t('Invalid or unsupported latency distribution; original measurements remain available.','Некорректное или неподдерживаемое распределение; исходные замеры доступны.')}</p>:null;
  const threshold=latencyBounds[selected]!;
  const thresholdLabel=`≤ ${fmt(threshold,3)} ${t('ms','мс')}`;
  return <section className="latency-distribution" aria-labelledby={id}>
    <header>
      <div><h3 id={id}><ChartNoAxesCombined size={17} aria-hidden="true"/>{t('Latency distribution','Распределение задержек')}</h3><p>{t('Exact cumulative share of successful HTTP responses at each measured threshold.','Точная накопленная доля успешных HTTP-ответов для каждого порога.')}</p></div>
      <small>{t('Log₂ latency scale','Шкала задержки log₂')}</small>
    </header>
    <small className="distribution-scroll-hint">{t('Swipe or scroll to view the full scale','Прокрутите для просмотра всей шкалы')}</small>
    <div className="distribution-scroll" ref={scroller} tabIndex={0} role="region" aria-label={t('Scrollable latency distribution plot','Прокручиваемый график распределения задержек')}>
      <svg viewBox={`0 0 ${width} ${height}`} aria-hidden="true">
        {[0,25,50,75,100].map(value=><g key={value}><line className="distribution-grid" x1={left} x2={width-right} y1={y(value)} y2={y(value)}/><text x={left-7} y={y(value)+4} textAnchor="end">{value}%</text></g>)}
        {latencyBounds.map((bound,i)=><g key={bound}><line className="distribution-grid vertical" x1={x(i)} x2={x(i)} y1={y(100)} y2={y(0)}/>{i%2===0&&<text x={x(i)} y={height-bottom+17} textAnchor="middle">{fmt(bound,3)}</text>}</g>)}
        <text x={width-right} y={height-3} textAnchor="end">{t('ms','мс')}</text>
        {rows.map(({mode,d})=>d&&d.sample_count>0?<path key={mode} className={`distribution-line ${mode}`} d={step(d)}/>:null)}
        <line x1={x(selected)} x2={x(selected)} y1={y(100)} y2={y(0)} className="distribution-cursor"/>
        {rows.map(({mode,d})=>{const percent=thresholdPercent(d,selected);return percent===undefined?null:<circle key={mode} cx={x(selected)} cy={y(percent)} r={4.5} className={`distribution-dot ${mode}`}/>;})}
      </svg>
    </div>
    <label className="distribution-threshold"><span>{t('Inspect a latency threshold','Выбрать порог задержки')}</span><strong>{thresholdLabel}</strong><input type="range" min={0} max={latencyBounds.length-1} step={1} value={selected} aria-valuetext={thresholdLabel} onChange={event=>setSelected(Number(event.target.value))}/></label>
    <div className="timeline-readout distribution-readout">
      {rows.map(({mode,d})=>{const percent=thresholdPercent(d,selected),count=d?.buckets[selected]?.cumulative;return <div key={mode} className={mode} data-distribution={mode}>
        <span className="timeline-mode"><i aria-hidden="true"/>{phaseLabel(mode,t)}</span>
        <strong>{percent===undefined?'—':fmt(percent,1)+'%'}</strong>
        <small>{d?fmt(count??0,0)+' / '+fmt(d.sample_count,0)+' '+t('responses','ответов'):t('Not recorded','Не измерено')}</small>
        <small>{d?.min_ms!==undefined&&d.max_ms!==undefined?`${fmt(d.min_ms,6)}–${fmt(d.max_ms,6)} ${t('ms','мс')}`:'—'}{d&&d.overflow>0?` · >8192: ${d.overflow}`:''}</small>
      </div>;})}
    </div>
    <p className="plot-caption">{t('Dashed / solid / dotted lines show direct / cold / warm. The steps between bucket boundaries are lower bounds; no interpolation. The selected threshold is for inspection, not an SLA.','Штриховая / сплошная / точечная линии: напрямую / холодный / прогретый кэш. Ступени между порогами — нижние границы, без интерполяции. Выбранный порог не является SLA.')}</p>
    <details className="distribution-exact"><summary>{t('Exact cumulative counts','Точные накопленные количества')}</summary>
      <Table heads={[t('Latency ≤','Задержка ≤'),...modes.map(m=>phaseLabel(m,t))]}>
        {latencyBounds.map((bound,i)=><tr key={bound}><th scope="row">{fmt(bound,3)} {t('ms','мс')}</th>{rows.map(({mode,d})=><td key={mode}>{d?.buckets[i]?.cumulative??'—'}</td>)}</tr>)}
        <tr><th scope="row">&gt;8192 {t('ms','мс')}</th>{rows.map(({mode,d})=><td key={mode}>{d?.overflow??'—'}</td>)}</tr>
        <tr><th scope="row">{t('Successful samples','Успешные наблюдения')}</th>{rows.map(({mode,d})=><td key={mode}>{d?.sample_count??'—'}</td>)}</tr>
      </Table>
    </details>
  </section>;
}
