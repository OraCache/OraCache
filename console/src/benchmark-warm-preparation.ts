import type {Translate} from './i18n';

export interface WarmPreparation {
  status:'settled'|'pending'|'unavailable';wait_ms:number;samples:number;expected_queues:number;first_pending?:number;last_pending?:number;
}
export function warmPreparationLabel(status:WarmPreparation['status'],t:Translate){
  switch(status){
    case 'settled':return t('Replication queues settled','Очереди репликации опустели');
    case 'pending':return t('Replication queues still had pending work','В очередях репликации осталась работа');
    case 'unavailable':return t('Replication queue check unavailable','Проверка очередей репликации недоступна');
  }
}
export const warmPreparationCaveat=(t:Translate)=>t('Zero pending work observed twice before timing is not proof of cache data residency.','Нулевая очередь в двух наблюдениях до замера не доказывает, что данные остаются в кэше.');
