import {Check,Database,Network,ScanLine} from 'lucide-react';
import type { Run } from './benchmark';
import {useI18n} from './i18n';

export const experimentPresets=[
  {id:'local_overview',view:'overview',dbRTT:0,en:'Local baseline',ru:'Локальный замер',detail:'Overview · 0 / 0 / 0',detailRU:'Расширенный · 0 / 0 / 0',icon:Network},
  {id:'database_wan',view:'overview',dbRTT:60,en:'Database only +60 ms',ru:'Только БД +60 мс',detail:'Overview · 0 / 0 / 60',detailRU:'Расширенный · 0 / 0 / 60',icon:Database},
  {id:'indexed_local',view:'basic',dbRTT:0,en:'Indexed lookup',ru:'Индексный поиск',detail:'Basic · 0 / 0 / 0',detailRU:'Базовый · 0 / 0 / 0',icon:ScanLine},
] as const;
export type ExperimentPreset=typeof experimentPresets[number]['id'];
type Settings=Run['settings'];

/** A draft, never an executed benchmark. The first pair differs only in the
 * configured DB link delay; the third changes the SQL/payload workload. */
export function experimentSettings(id:ExperimentPreset,targets:readonly string[]):Settings {
  const preset=experimentPresets.find(p=>p.id===id)!;
  return {scenario:'read',view:preset.view,access_pattern:'hot',requests:300,concurrency:8,rate_mode:'fixed',rps:100,seed:42,
    network:{client_rtt_ms:0,cache_rtt_ms:0,db_rtt_ms:preset.dbRTT,replication_rtt_ms:Object.fromEntries(targets.map(target=>[target,0]))}};
}

export function selectedExperiment(settings:Settings):ExperimentPreset|undefined {
  const network=settings.network;
  if(settings.requests!==300||settings.concurrency!==8||settings.rps!==100||(settings.rate_mode??'fixed')!=='fixed'||settings.seed!==42||(settings.access_pattern??'hot')!=='hot'||
    !network||network.client_rtt_ms!==0||network.cache_rtt_ms!==0||Object.values(network.replication_rtt_ms??{}).some(rtt=>rtt!==0))return undefined;
  return experimentPresets.find(p=>settings.view===p.view&&network.db_rtt_ms===p.dbRTT)?.id;
}

export function QuickExperiments({settings,disabled,prepare}:{settings:Settings;disabled:boolean;prepare:(id:ExperimentPreset)=>void}) {
  const {t}=useI18n();
  const selected=selectedExperiment(settings);
  return <section className="quick-experiments" aria-label={t('Quick experiment presets','Быстрые эксперименты')}>
    <div className="quick-experiments-title"><strong>{t('Quick experiments','Быстрые эксперименты')}</strong><small>{t('Prepare settings only','Только настройки')}</small></div>
    <div className="quick-experiment-choices" role="group" aria-label={t('Prepare an experiment','Подготовить эксперимент')}>
      {experimentPresets.map(({id,en,ru,detail,detailRU,icon:Icon})=><button type="button" key={id} disabled={disabled} aria-pressed={selected===id} onClick={()=>prepare(id)}>
        <Icon size={16} aria-hidden="true"/><span><b>{t(en,ru)}</b><small>{t(detail,detailRU)} {t('ms RTT','мс RTT')}</small></span>{selected===id&&<Check size={15} aria-hidden="true"/>}
      </button>)}
    </div>
    <small className="quick-experiment-settings">{t('300 requests/phase · 8 concurrent · 100 RPS · hot 80/20 · seed 42. Start manually.','300 запросов/этап · 8 параллельно · 100 RPS · горячие 80/20 · seed 42. Запуск вручную.')}</small>
  </section>;
}
