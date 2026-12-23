import { useState } from 'react';
import { ArrowDown, Check, Copy, GitBranch, Layers3, Server, ShieldCheck } from 'lucide-react';
import { useI18n } from './i18n';
import type { Run } from './benchmark';
import { Table } from './ui';

export interface RegionTopology {
  id:string; role:string;
  gateways: {id:string; ready:boolean}[];
  partitions:{id:number; group_id:string; leader:string; replicas:{id:string; ready?:boolean; role?:string}[]}[];
  replication_proxy_count?:number;
}
export interface BenchmarkTopology {
  ready:boolean; revision:number|string; partition_count:number;
  regions:RegionTopology[]; replication_targets?:string[]; error?:string;
}
export interface Distribution {
  attempted:number; p50_ms:number; p95_ms:number; p99_ms:number;
}
export interface ReplicationResult extends Distribution {
  region:string; delivered:number; mismatches:number; timeouts:number;
}
export interface WriteAck extends Distribution {
  success:number; errors:number;
}
type Shape={regions:number;partitions:number;replicas:number;gateways:number};
const defaultShape:Shape={regions:2,partitions:2,replicas:1,gateways:1};
export const validShape=(s:Shape)=>[1,2,3,4].includes(s.regions)&&[1,2,4].includes(s.partitions)&&[1,3].includes(s.replicas)&&[1,2].includes(s.gateways)&&s.regions*s.partitions*s.replicas<=12;
export const topologyCommand=(s:Shape)=>`python3 scripts/profile-topology.py up --regions ${s.regions} --partitions ${s.partitions} --replicas ${s.replicas} --gateways ${s.gateways}`;
const fmt=(locale:string,n:number,d=0)=>n.toLocaleString(locale,{minimumFractionDigits:d,maximumFractionDigits:d});
const roleName=(role:string,t:(en:string,ru:string)=>string)=>role==='master'?'Master':role==='slave'?'Slave':t('Unknown','Неизвестно');
const countNodes=(r:RegionTopology)=>new Set(r.partitions.flatMap(p=>p.replicas.map(rep=>rep.id))).size;
export function TopologySetup({active,topology}:{active:boolean;topology?:BenchmarkTopology}) {
  const {t}=useI18n();
  const [shape,setShape]=useState<Shape>(defaultShape);
  const [copied,setCopied]=useState(false);
  const [colima,setColima]=useState(false);
  const fields=[
    {key:'regions',title:t('Regions','Регионы'),options:[1,2,3,4]},
    {key:'partitions',title:t('Shards / region','Шарды / регион'),options:[1,2,4]},
    {key:'replicas',title:t('Replicas / shard','Реплики / шард'),options:[1,3]},
    {key:'gateways',title:t('Gateways / region','Gateway / регион'),options:[1,2]},
  ] as const;
  const command=topologyCommand(shape)+(colima?' --context colima':'');
  const valid=validShape(shape);
  const regionCount=topology?.regions?.length;
  return <details className="bench-disclosure topology-setup">
    <summary><span><GitBranch size={16} aria-hidden="true"/>{t('Configure demo topology','Конфигурация демостенда')}</span><small>{regionCount?regionCount+' '+t('regions','рег.')+' · '+topology?.partition_count+' '+t('shards','шард.'):t('Select a topology','Выбрать топологию')}</small></summary>
    <div className="topology-setup-body">
      <div className="topology-setup-fields">{fields.map(f=><label key={f.key}>{f.title}<select disabled={active} value={shape[f.key]} onChange={event=>{setCopied(false);setShape(s=>({...s,[f.key]:Number(event.target.value)}));}}>{f.options.map(n=><option key={n}>{n}</option>)}</select></label>)}</div>
      <label className="topology-context">{t('Docker context','Контекст Docker')}<select value={colima?'colima':'active'} disabled={active} onChange={event=>{setCopied(false);setColima(event.target.value==='colima');}}><option value="active">{t('Active Docker context','Активный контекст Docker')}</option><option value="colima">Colima (Mac)</option></select></label>
      <p className="topology-budget" data-invalid={!valid}>{shape.regions*shape.partitions*shape.replicas} / 12 Storage Nodes · {shape.regions*shape.gateways} Gateway{shape.replicas===1?' · RF1 ('+t('no redundancy','без отказоустойчивости')+')':' · RF3'}</p>
      {!valid?<p role="alert">{t('Select a smaller topology for this local demo.','Выберите конфигурацию с меньшим числом Storage Nodes.')}</p>:<>
        <p>{t('Run from the repository root on the Docker host. This starts an isolated stand; the existing :4088 demo and other projects remain unchanged. Configuration applies at startup, not to a running cluster.','Запустите из корня репозитория на машине с Docker. Поднимется отдельный стенд; текущий :4088 и другие проекты останутся нетронутыми. Конфигурация применяется при запуске, не на работающем кластере.')}</p>
        <div className="topology-command"><code>{command}</code><button type="button" disabled={active} onClick={()=>{void navigator.clipboard.writeText(command).then(()=>setCopied(true),()=>setCopied(false));}}>{copied?<Check size={15}/>:<Copy size={15}/>} {copied?t('Copied','Скопировано'):t('Copy','Копировать')}</button></div>
        <p>{t('Open the isolated stand after its readiness check. To change it, stop that stand first.','Откройте отдельный стенд после проверки готовности. Перед изменением конфигурации остановите именно этот стенд.')}{' '}<a href="http://127.0.0.1:4089/benchmark" target="_blank" rel="noreferrer">localhost:4089/benchmark</a></p>
        <code>python3 scripts/profile-topology.py down{colima?' --context colima':''}</code>
      </>}
      <p className="topology-scope-note">{t('The browser cannot directly control Docker. Intra-Raft link delays are not emulated. Read comparisons use the first master Gateway; additional Gateways are real instances, not a load-balanced pool.','Браузер не управляет Docker напрямую. Задержка внутри Raft не эмулируется. Чтения идут через первый Gateway master; дополнительные Gateway реальны, но не объединены здесь в балансируемый пул.')}</p>
    </div>
  </details>;
}
export function ClusterDiagram({topology,delays,change,disabled=false,replicationResults=[],motion=true}:{topology?:BenchmarkTopology;delays:Record<string,number>;change:(target:string,value:number)=>void;disabled?:boolean;replicationResults?:ReplicationResult[];motion?:boolean}) {
  const {t,locale}=useI18n();
  if (!topology||!topology.regions?.length) return <div className="topology-placeholder" role="status">{t('Waiting for live Control Plane topology…','Ожидание реальной топологии Control Plane…')}{topology?.error&&<small>{topology.error}</small>}</div>;
  const master=topology.regions.find(r=>r.role==='master');
  const followers=topology.regions.filter(r=>r!==master);
  const regionCard=(r:RegionTopology)=><article key={r.id} className={`topology-region ${r.role==='master'?'master':'slave'}`} data-region={r.id}>
    <header><span><Layers3 size={15} aria-hidden="true"/><strong>{r.id}</strong></span><i>{roleName(r.role,t)}</i></header>
    <div className="topology-gateways"><small>Gateway</small>{r.gateways.map((g,i)=><span key={g.id} data-ready={g.ready} title={g.ready?t('Ready','Готов'):t('Not ready','Не готов')}><Server size={13} aria-hidden="true"/>{g.id}{r===master&&i===0?<em title={t('Read benchmark gateway','Gateway теста чтений')}>{t('Read','Чтение')}</em>:null}</span>)}</div>
    <div className="topology-shards">{r.partitions.map(p=><div key={p.group_id} className="topology-shard"><small>{t('Shard','Шард')} {p.id}</small><div>{p.replicas.map(rep=><span key={rep.id} className={rep.id===p.leader?'leader':'follower'} data-ready={rep.ready} title={rep.id+' · '+(rep.role??(rep.id===p.leader?'leader':'replica'))+' · '+(rep.ready?t('Ready','Готов'):t('Not ready','Не готов'))}>{rep.id===p.leader?'L':rep.role==='learner'?'N':'R'}<span className="topology-replica-id">{rep.id}</span></span>)}</div></div>)}</div>
    <footer>{r.partitions.length} {t('shards','шард.')} · {countNodes(r)} {t('nodes','узлов')}</footer>
  </article>;
  return <section className="bench-topology" aria-label={t('Actual cluster topology','Фактическая топология кластера')}>
    <div className="topology-title"><span><ShieldCheck size={15} aria-hidden="true"/>{t('Control Plane topology','Топология Control Plane')}</span><small>{topology.ready?t('Ready','Готова'):t('Not ready','Не готова')} · rev {topology.revision} · {topology.partition_count} {t('shards','шард.')}</small></div>
    {topology.error&&<p role="alert">{topology.error}</p>}
    {master?regionCard(master):null}
    {followers.length>0&&<div className="topology-slaves" style={{gridTemplateColumns:`repeat(${followers.length}, minmax(0,1fr))`}}>{followers.map(r=>{
      const target=topology.replication_targets?.includes(r.id)??false;
      const result=replicationResults.find(v=>v.region===r.id);
      const delay=delays[r.id]??0;
      return <div className="topology-replication-branch" key={r.id}>
        <div className="topology-replication-link" data-observed={!!result&&result.delivered>0}><span className="replication-arrow" aria-hidden="true"><ArrowDown size={17}/>{result&&result.delivered>0&&motion&&<i className="replication-dot"/>}</span><label>{t('Replication RTT','RTT репликации')}<span><input aria-label={t('Replication RTT to ','RTT репликации в ')+r.id} type="number" min={0} max={200} step={1} value={Number.isNaN(delay)?'':delay} disabled={disabled||!target} onChange={e=>change(r.id,e.target.valueAsNumber)}/> {t('ms','мс')}</span></label>{result&&<small>{fmt(locale,result.delivered)} / {fmt(locale,result.attempted)} {t('delivered','доставлено')}</small>}</div>
        {regionCard(r)}
      </div>;})}</div>}
    <div className="topology-legend"><span><i className="legend-leader"/> Leader</span><span><i className="legend-replica"/> Replica</span>{followers.length>0&&<span>{t('Async replication · added RTT, not lag','Асинхронная репликация · заданный RTT, не отставание')}</span>}</div>
  </section>;
}
export function ReplicationMonitor({run,network,starting=false}:{run?:Run;network:React.ReactNode;starting?:boolean}) {
  const {t,locale}=useI18n();
  const [percentile,setPercentile]=useState<'p50_ms'|'p95_ms'|'p99_ms'>('p50_ms');
  const results=run?.replication_results??[];
  const ack=run?.write_ack;
  const used=run?.settings.scenario==='replication';
  const progress=used&&run.total?Math.min(100,run.completed*100/run.total):0;
  const status=starting?t('Starting…','Запуск…'):run?.state==='running'?t('Measuring','Идёт измерение'):run?.state==='done'?t('Comparison complete','Сравнение завершено'):run?.state==='error'?t('Comparison failed','Ошибка сравнения'):t('Ready','Готово');
  const max=Math.max(1,...results.filter(r=>r.delivered>0).map(r=>r[percentile]));
  const measured=(n:number,v:number)=>n>0?fmt(locale,v,2):'—';
  return <section className="bench-instrument" aria-label={t('Regional replication telemetry','Телеметрия репликации')}>
    <header className="instrument-header"><div><h2>{t('Replication telemetry','Телеметрия репликации')}</h2><span role="status" className="instrument-status">{status}</span></div><div className="instrument-progress"><strong>{fmt(locale,progress)}%</strong><progress value={progress} max="100" aria-label={t('Experiment progress','Прогресс эксперимента')}/></div></header>
    <div className="instrument-live-row">{network}<aside className="replication-ack">
      <small>{t('Master write ACK','Подтверждение записи master')}</small><strong>{ack?measured(ack.success,ack.p95_ms):'—'} <span>{t('ms','мс')} p95</span></strong>
      <dl><dt>{t('Confirmed','Подтверждено')}</dt><dd>{ack?`${fmt(locale,ack.success)} / ${fmt(locale,ack.attempted)}`:'—'}</dd><dt>{t('Errors','Ошибки')}</dt><dd>{ack?fmt(locale,ack.errors):'—'}</dd><dt>p50</dt><dd>{ack?measured(ack.success,ack.p50_ms):'—'} {t('ms','мс')}</dd><dt>p99</dt><dd>{ack?measured(ack.success,ack.p99_ms):'—'} {t('ms','мс')}</dd></dl>
    </aside></div>
    <div className="replication-measurements">{run?.topology&&<small className="replication-topology-snapshot">{t('Measured topology','Топология замера')}: {run.topology.regions.length} {t('regions','регионов')} · {run.topology.partition_count} {t('shards per region','шардов/регион')} · rev {run.topology.revision}</small>}<div className="replication-chart-heading"><h3>{t('Observed delivery after master ACK','Наблюдаемая доставка после ACK master')}</h3><div className="instrument-options" role="group" aria-label={t('Lag percentile','Перцентиль задержки доставки')}>{(['p50_ms','p95_ms','p99_ms'] as const).map(p=><button key={p} type="button" aria-pressed={p===percentile} onClick={()=>setPercentile(p)}>{p.slice(0,3)}</button>)}</div></div>
      {!results.length?<p className="plot-caption">{t('No completed replication observations yet.','Пока нет завершённых измерений репликации.')}</p>:results.map(r=><div className="replication-chart-row" key={r.region}><b>{r.region}<small className="replication-measured-rtt">{t('Run RTT','RTT прогона')} +{fmt(locale,run?.settings.network?.replication_rtt_ms?.[r.region]??0)} {t('ms','мс')}</small></b><div className="replication-chart-track" aria-hidden="true">{r.delivered>0&&<div style={{transform:`scaleX(${Math.min(1,r[percentile]/max)})`}}/>}</div><strong>{measured(r.delivered,r[percentile])} {t('ms','мс')}</strong><small>{fmt(locale,r.delivered)}/{fmt(locale,r.attempted)} {t('delivered','доставлено')}</small></div>)}
      <p className="plot-caption">{results.some(r=>r.delivered>0)&&<>{percentile.slice(0,3)+t('. Scale: 0–','. Шкала: 0–')}{fmt(locale,max,1)} {t('ms.','мс.')} </>}{t('A strictly local slave read observes the value; this is not network RTT.','Значение проверяется локальным чтением slave; это не сетевая RTT.')}</p>
    </div>
    <details className="bench-disclosure replication-detail"><summary><span>{t('Exact replication measurements','Точные измерения репликации')}</span></summary>
      <Table heads={[t('Region','Регион'),t('Attempted','Записей'),t('Delivered','Доставлено'),t('Mismatches','Расхождения'),t('Timeouts','Таймауты'),'p50 '+t('ms','мс'),'p95 '+t('ms','мс'),'p99 '+t('ms','мс')]}>
        {results.map(r=><tr key={r.region}><th scope="row">{r.region}</th><td>{r.attempted}</td><td>{r.delivered}</td><td>{r.mismatches}</td><td>{r.timeouts}</td><td>{measured(r.delivered,r.p50_ms)}</td><td>{measured(r.delivered,r.p95_ms)}</td><td>{measured(r.delivered,r.p99_ms)}</td></tr>)}
      </Table>
      {used&&<div className="bench-export"><a className="button" download="oracache-replication.json" href={'data:application/json;charset=utf-8,'+encodeURIComponent(JSON.stringify(run,null,2))}>{t('Download run JSON','Скачать JSON прогона')}</a></div>}
    </details>
  </section>;
}
