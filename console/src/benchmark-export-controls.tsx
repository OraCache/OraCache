import { useEffect, useRef, useState } from 'react';
import { Download } from 'lucide-react';
import type { Run } from './benchmark';
import { useI18n, type Translate } from './i18n';
import { message } from './api';
import { downloadText, fetchRawRecord, fetchRecordSet, RecordExportError, validRecordID, type RawRunRecord } from './benchmark-record-export';

interface ExportFile {filename:string;mime:string;content:string;}
function exportError(e:unknown,t:Translate):string {
  if(e instanceof RecordExportError)return `#${e.id.slice(0,8)} · ${({
    evicted:t('This run is no longer retained. Export the remaining records separately.','Этот прогон больше не хранится. Экспортируйте остальные записи отдельно.'),
    unavailable:t('The original record could not be loaded.','Не удалось загрузить исходную запись.'),
    invalid:t('Invalid original record.','Некорректная исходная запись.'),
    changed:t('The requested run changed or is not terminal.','Запрошенный прогон изменился или не завершён.'),
  })[e.reason]}`;
  return message(e);
}

/** Snapshot IDs and format at click. On navigation abort the pending export;
 * no file is emitted from a partial set or a changed record. */
export function RecordedDownload({runs,label,build,allowCurrent=false}:{runs:readonly Run[];label:string;build:(records:readonly RawRunRecord[])=>ExportFile;allowCurrent?:boolean}) {
  const {t}=useI18n();
  const controller=useRef<AbortController|undefined>(undefined);
  const [progress,setProgress]=useState<number>();
  const [error,setError]=useState('');
  useEffect(()=>()=>{controller.current?.abort();},[]);
  const valid=runs.length>0&&runs.length<=8&&runs.every(run=>validRecordID(run.id));
  if(!valid)return null;
  async function download(){
    if(controller.current)return;
    const ids=runs.map(run=>run.id!);
    const current=allowCurrent&&runs.length===1&&runs[0]!.state==='running';
    const signalController=new AbortController();
    controller.current=signalController;setProgress(0);setError('');
    try{
      const records=current?[await fetchRawRecord(ids[0]!,signalController.signal,true)]:await fetchRecordSet(ids,signalController.signal,count=>{if(!signalController.signal.aborted)setProgress(count);});
      if(!signalController.signal.aborted){
        const file=build(records);
        downloadText(file.filename,file.mime,file.content);
      }
    }catch(e){if(!signalController.signal.aborted)setError(exportError(e,t));}
    finally{if(controller.current===signalController){controller.current=undefined;if(!signalController.signal.aborted)setProgress(undefined);}}
  }
  return <div className="recorded-download"><button type="button" className="button" disabled={progress!==undefined} onClick={()=>{void download();}}><Download size={15} aria-hidden="true"/>{progress===undefined?label:`${t('Preparing','Подготовка')} ${progress}/${runs.length}`}</button>{error&&<small role="alert" className="record-download-error">{error}</small>}</div>;
}
export function RawRunDownload({run}:{run?:Run}) {
  const {t}=useI18n();
  if(!run?.id||run.state==='idle')return null;
  return <RecordedDownload key={run.id} runs={[run]} allowCurrent label={t('Download run JSON','Скачать JSON прогона')} build={records=>{
    const record=records[0]!;
    return {filename:`oracache-${record.run.settings.scenario==='stress'?'stress':record.run.settings.scenario==='replication'?'replication':'benchmark'}-${record.run.id!.slice(0,8)}.json`,mime:'application/json;charset=utf-8',content:record.raw};
  }}/>;
}
