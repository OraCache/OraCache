import { problemText, statusText, useI18n } from './i18n';
import { useMemo, useRef, useState } from 'react';
import { Link, useSearchParams } from 'react-router';
import { ArrowLeftRight, Braces, Clipboard, Database, Download, FileCode2, KeyRound, Layers3, MapPin, Pencil, Play, Plus, Search, Trash2 } from 'lucide-react';
import type { ClusterProps } from './cluster';
import { ApiError, message, send } from './api';
import { Badge, bytes, clock, Details, Empty, Heading, Panel, Problem } from './ui';
import { decodeBase64, detect, encodeValue, formatJSON, present, revision } from './value';
import { isManualProfileKey } from './demo-key';
import './console-views.css';
import type { Format } from './value';

interface Served { readonly region?: string; readonly instance?: string; readonly failover?: boolean }
interface Result {
  readonly status?: string;
  readonly rev?: string;
  readonly latest_rev?: string;
  readonly data?: string;
  readonly expires_at?: string;
  readonly hard_expires_at?: string;
  readonly served_by?: Served;
  readonly retained_revs?: readonly string[];
  readonly items?: readonly Result[];
}
interface Call { readonly transport: string; readonly duration_ms: number; readonly result: Result }
export interface Comparison {
  readonly region: string;
  readonly status?: string;
  readonly rev?: string;
  readonly latest_rev?: string;
  readonly observed: string;
  readonly bytes?: number;
  readonly sha256?: string;
  readonly served_by?: Served;
  readonly error?: string;
}
const statusLabel = (status: string | undefined) => status?.replace(/^(GET|PUT|DELETE)_STATUS_/, '') ?? 'UNSPECIFIED';
const isHit = (result: Result | undefined) => statusLabel(result?.status) === 'HIT';
// latest_rev is a CAS token, not proof that this version still exists.
export function retainedVersions(result:Result):readonly string[] {
  if(result.retained_revs!==undefined)return result.retained_revs;
  return isHit(result)&&result.rev&&result.rev!=='0'?[result.rev]:[];
}
const formats: readonly Format[] = ['JSON', 'Text', 'Base64', 'Hex', 'Profile'];
export function comparisonSummary(items:readonly Comparison[]) {
  const local=(item:Comparison)=>!item.error&&item.served_by?.region===item.region&&!item.served_by.failover;
  const hits=items.filter(item=>local(item)&&statusLabel(item.status)==='HIT'&&!!item.rev&&!!item.sha256);
  const misses=items.filter(item=>local(item)&&statusLabel(item.status)==='MISS');
  const revisions=new Set(hits.map(item=>item.rev));
  const hashes=new Set(hits.map(item=>item.sha256));
  const complete=hits.length+misses.length===items.length;
  const state:'single'|'different'|'incomplete'|'same'|'all-miss'=items.length<2?'single':revisions.size>1||hashes.size>1||hits.length>0&&misses.length>0?'different':!complete?'incomplete':hits.length===items.length?'same':misses.length===items.length?'all-miss':'incomplete';
  return {state,observed:hits.length+misses.length,hits:hits.length,misses:misses.length,total:items.length,revision:hits.length>0&&revisions.size===1?hits[0]?.rev:undefined,identicalBytes:hits.length>1&&hashes.size===1};
}
function RegionalComparisonSummary({items,keyName}:{items:readonly Comparison[];keyName:string}) {
  const {t}=useI18n();
  const stats=comparisonSummary(items);
  const labels={single:t('Single region observed','Наблюдается один регион'),different:t('Observed responses differ','Наблюдаемые ответы различаются'),incomplete:t('Incomplete local observations','Не все регионы подтверждены'),same:t('Same revision and bytes','Ревизия и байты совпадают'), 'all-miss':t('All local reads returned MISS','Все локальные чтения: MISS')};
  return <div className="compare-summary" data-state={stats.state}>
    <small>{keyName}</small><Badge label={labels[stats.state]} tone={stats.state==='same'?'good':stats.state==='different'?'warn':'neutral'}/>
    <div><b>{stats.observed}/{stats.total}</b><span>{t('confirmed local responses','подтверждённых локальных ответов')}</span></div>
    <div className="compare-summary-counts"><span>HIT <b>{stats.hits}</b></span><span>MISS <b>{stats.misses}</b></span><span>{t('Other / unknown','Другие / неизвестно')} <b>{stats.total-stats.observed}</b></span></div>
    {stats.state==='same'&&stats.revision&&<small>{t('Revision','Ревизия')} {stats.revision}</small>}
    <p>{t('Independent local-only reads at their observation times, not an atomic global snapshot.','Независимые локальные чтения в моменты замеров, не атомарный глобальный снимок.')}</p>
  </div>;
}


export function DataPage({ config }: ClusterProps) {
  const { t, lang, locale } = useI18n();
  const tabNames = { Value: t('Value', 'Значение'), Metadata: t('Metadata', 'Метаданные'), Raw: t('Raw', 'Байты') };
  const formatName = (item: Format) => item === 'Text' ? t('Text', 'Текст') : item === 'Profile' ? t('Profile', 'Профиль') : item;
  const [params]=useSearchParams();
  const requestedKey=params.get('demoKey');
  const prefilled=isManualProfileKey(requestedKey)?requestedKey:undefined;
  const [regionValue, setRegion] = useState(params.get('region')??'');
  const region = config?.regions.some(item=>item.id===regionValue)?regionValue:config?.regions[0]?.id??'';
  const [key, setKey] = useState(prefilled??'');
  const [active, setActive] = useState('');
  const [prefix, setPrefix] = useState('');
  const [known, setKnown] = useState<readonly string[]>([]);
  const [rev, setRev] = useState('');
  const [expected, setExpected] = useState('');
  const [result, setResult] = useState<Result>();
  const [call, setCall] = useState<Call>();
  const [versions, setVersions] = useState<readonly string[]>([]);
  const [comparison, setComparison] = useState<readonly Comparison[]>([]);
  const [diff, setDiff] = useState<readonly [Result, Result]>();
  const [prior, setPrior] = useState('');
  const [value, setValue] = useState('');
  const [format, setFormat] = useState<Format>('JSON');
  const [tab, setTab] = useState<'Value' | 'Metadata' | 'Raw'>('Value');
  const [edit, setEdit] = useState(false);
  const [batch, setBatch] = useState(false);
  const [batchInput, setBatchInput] = useState('[]');
  const [batchOutput, setBatchOutput] = useState('');
  const [error, setError] = useState('');
  const [busy, setBusy] = useState(false);
  const input = useRef<HTMLInputElement>(null);
  const write = Boolean(config?.write_enabled);
  const raw = result?.data ?? '';
  const status = statusLabel(call?.result.status);
  const size = isHit(result) ? decodeBase64(raw).byteLength : undefined;

  const matches = known.filter(item => item.startsWith(prefix));
  const withAction = async (action: () => Promise<void>): Promise<void> => {
    setError('');
    setBusy(true);
    try { await action(); }
    catch (issue) {
      const suffix = issue instanceof ApiError && issue.transport ? ` · ${issue.transport} · ${issue.duration ?? 0} ${t('ms', 'мс')}` : '';
      const detail = message(issue);
      const local = detail === 'Revision must fit an unsigned 64-bit integer.'
        ? t(detail, 'Ревизия должна быть целым беззнаковым 64-битным числом.')
        : detail === 'Hex requires complete byte pairs.' ? t(detail, 'Введите байты парами шестнадцатеричных цифр.') : problemText(detail, lang);
      setError((issue instanceof ApiError ? t('Request failed: ', 'Ошибка запроса: ') : '') + local + suffix);
    }
    finally { setBusy(false); }
  };
  const invoke = (method: string, body: unknown): Promise<Call> => send(`/data/${method}?region=${encodeURIComponent(region)}`, body);
  const remember = (item: string) => setKnown(old => [item, ...old.filter(previous => previous !== item)].slice(0, 80));
  const clearValue = () => {
    setResult(undefined); setCall(undefined); setVersions([]); setDiff(undefined); setPrior('');
  };
  const clear = () => { clearValue(); setComparison([]); };
  const choose = async (next: Format, data: string): Promise<void> => {
    const output = next === 'Profile' ? await send<{ shown: string }>('/profile/decode', { data }) : { shown: present(data, next) };
    setValue(output.shown); setFormat(next);
  };
  const read = async (selected: string, selectedRev = rev): Promise<void> => {
    const normalized = selected;
    if (!normalized) throw new Error(t("Enter a cache key.", "Введите ключ кэша."));
    if(normalized!==key)clear();else clearValue();
    setValue(''); setKey(normalized); setActive(normalized); setEdit(false); setTab('Value');
    const next = await invoke('get', { key: normalized, rev: revision(selectedRev || '0'), include_retained_revs: true });
    const response = next.result;
    remember(normalized); setCall(next); setResult(response);
    setVersions(retainedVersions(response));
    if (isHit(response)) await choose(detect(response.data ?? ''), response.data ?? '');
    else setValue('');
  };
  const put = async (): Promise<void> => {
    const target = key;
    if (!target) throw new Error(t("Enter a cache key.", "Введите ключ кэша."));
    const data = format === 'Profile' ? (await send<{ data: string }>('/profile/encode', { shown: value })).data : encodeValue(value, format);
    const next = await invoke('put', { key: target, data, ...(expected ? { expected_rev: revision(expected) } : {}) });
    setCall(next);
    if (statusLabel(next.result.status) === 'OK') {
      setComparison([]); setRev('');
      try { await read(target, ''); }
      finally { setCall(next); setEdit(false); }
    }
  };
  const remove = async (): Promise<void> => {
    const target = key;
    const selected = revision(rev || '0');
    const next = await invoke('delete', { key: target, rev: selected });
    setCall(next); setComparison([]);
    try { await read(target, ''); }
    finally { setRev(''); setCall(next); }
  };
  const compare = async (): Promise<void> => {
    const target = key;
    if (!target) throw new Error(t("Enter a cache key.", "Введите ключ кэша."));
    setComparison(await send<readonly Comparison[]>('/compare', { key: target }));
  };
  const compareVersions = async (): Promise<void> => {
    if (!isHit(result)) return;
    const { result: second } = await invoke('get', { key: active, rev: revision(prior) });
    if (!isHit(second)) throw new Error(t(`Revision ${prior} returned ${statusLabel(second.status)}.`, `Ревизия ${prior}: ${statusText(statusLabel(second.status), lang)}.`));
    if (result) setDiff([result, second]);
  };
  const download = () => {
    const blob = new Blob([Uint8Array.from(decodeBase64(raw))], { type: 'application/octet-stream' });
    const url = URL.createObjectURL(blob);
    const link = document.createElement('a'); link.href = url; link.download = 'oracache-value.bin'; link.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  };
  const changeKey = (next: string) => {
    setKey(next); setComparison([]); setDiff(undefined);
    // Never leave an old value/revision actionable under a different key.
    // An unbound new-key draft remains editable while its name is entered.
    if(active&&next!==active){clear();setActive('');setValue('');setEdit(false);setExpected('');setRev('');}
  };
  const batchRun = (method: 'batch-get' | 'batch-put') => withAction(async () => {
    const items: unknown = JSON.parse(batchInput);
    if (!Array.isArray(items)) throw new Error(t("Enter a JSON array of RPC request items.", "Введите массив JSON с элементами RPC-запроса."));
    const next = await invoke(method, { items });
    setBatchOutput(JSON.stringify(next, null, 2));
  });

  return <>
    <Heading icon={<Database size={28} />} title={t("Data Explorer", "Данные кэша")} caption={t("Inspect cached bytes, retained revisions and regional responses", "Значения ключей, сохранённые ревизии и ответы регионов")}
      action={<button onClick={() => setBatch(!batch)}><Layers3 size={16} />{batch ? t("Close Batch", "Закрыть панель") : t("Batch operations", "Пакетные операции")}</button>} />
    {prefilled&&key===prefilled&&!result&&<div className="manual-key-notice"><KeyRound size={18} aria-hidden="true"/><div><b>{t('Synthetic profile key','Тестовый ключ профиля')}</b><p>{t('The key is prefilled from an actual manual cache response. Press GET to read it; the entry may have expired since that response.','Ключ заполнен по фактическому ручному ответу кэша. Нажмите GET: с момента ответа запись могла истечь.')}</p></div><Link className="button" to="/benchmark?scenario=read">{t('Back to benchmark','К тесту кэша')}</Link></div>}
    <form className="data-toolbar" onSubmit={e => { e.preventDefault(); void withAction(() => read(key)); }}>
      <label>{t("Region", "Регион")}<select value={region} disabled={busy} onChange={e => { setRegion(e.target.value); clear(); setActive(''); setValue(''); setExpected(''); setEdit(false); }}>
        {config?.regions.map(item => <option key={item.id}>{item.id}</option>)}</select></label>
      <label className="key-field">{t("Cache key", "Ключ кэша")}<div className="search-input"><Search size={17} /><input ref={input} placeholder={t("Enter a key, e.g. profile:42", "Введите ключ, например profile:42")} value={key} onChange={e => changeKey(e.target.value)} disabled={busy} /></div></label>
      <label className="rev-field">{t("Revision", "Ревизия")}<input inputMode="numeric" placeholder={t("Latest", "Последняя")} value={rev} onChange={e => setRev(e.target.value)} disabled={busy} /></label>
      <div className="row data-actions">
        <button type="button" className={write?'primary':undefined} disabled={busy || !write} onClick={() => { clear(); setKey(''); setActive(''); setValue(''); setExpected('0'); setRev(''); setEdit(true); setTab('Value'); input.current?.focus(); }}><Plus size={17} />{t("Create Key", "Создать ключ")}</button>
        <button type="submit" className={!write?'primary':undefined} disabled={busy || !region || !key}><Play size={15} />GET</button>
        <button type="button" disabled={busy || !write || !key} onClick={() => {
          if (!edit) { setExpected(active===key?result?.latest_rev??'':''); setEdit(true); setTab('Value'); }
          else void withAction(put);
        }}><Pencil size={15} />PUT</button>
        <button type="button" className="danger" disabled={busy || !write || !key} onClick={() => {
          if (window.confirm(rev && rev !== '0' ? t(`Delete revision ${rev} for this key?`, `Удалить ревизию ${rev} этого ключа?`) : t("Delete every revision of this key?", "Удалить все ревизии этого ключа?"))) void withAction(remove);
        }}><Trash2 size={15} />DELETE</button>
      </div>
    </form>
    {!write && <div className="quiet-banner">{t("Read-only connection · writes are disabled on the server.", "Только чтение: сервер не разрешает запись.")}</div>}
    {error && <Problem>{error}</Problem>}
    {batch && <Panel className="spaced" title={t("Batch operations", "Пакетные операции")} icon={<Layers3 size={18} />}><div className="panel-body">
      <p className="muted">{t("JSON array, up to 100 request items. Use strings for revisions and Base64 for data.", "Массив JSON, не более 100 запросов. Передавайте ревизии строками, а данные в Base64.")}</p>
      <textarea className="editor" aria-label={t("Batch JSON request", "Пакетный запрос в JSON")} value={batchInput} onChange={e => setBatchInput(e.target.value)} />
      <div className="row"><button disabled={busy || !region} onClick={() => void batchRun('batch-get')}>BatchGet</button>
        <button disabled={busy || !write || !region} onClick={() => { if (window.confirm(t("Write the batch to the cache?", "Записать весь пакет в кэш?"))) void batchRun('batch-put'); }}>BatchPut</button></div>
      {batchOutput && <pre className="editor-output">{batchOutput}</pre>}
    </div></Panel>}
    <div className="data-workspace">
      <Panel title={t("Session Keys", "Ключи сеанса")} icon={<KeyRound size={17} />} className="keys-panel">
        <div className="key-filter"><input aria-label={t("Filter known keys by prefix", "Фильтр ключей по префиксу")} placeholder={t("Filter by prefix", "Введите префикс")} value={prefix} onChange={e => setPrefix(e.target.value)} /></div>
        {known.length === 0 ? <Empty>{t("Open a key to begin. Cluster-wide scanning is unavailable.", "Откройте ключ по имени. Просмотр всех ключей кластера недоступен.")}</Empty> : matches.length === 0 ? <Empty>{t('No keys match this prefix.', 'Нет ключей с таким префиксом.')}</Empty> : <ul className="key-list">
          {matches.map(item => <li key={item}><button disabled={busy} className={item === active ? 'current' : ''} onClick={() => { setRev(''); void withAction(() => read(item, '')); }}><KeyRound size={16} />{item}</button></li>)}
        </ul>}
        {known.length > 0 && <div className="panel-note">{t("Keys accessed in this session", "Ключи, открытые в этом сеансе")}</div>}
      </Panel>
      <Panel title={active || (edit ? t("New cache value", "Новое значение") : t("Value workspace", "Данные ключа"))} icon={<KeyRound size={19} />}
        action={call && <Badge label={status} />} className="value-panel">
        <div className="value-meta">
          <span><MapPin size={14} />{result?.served_by?.region ?? region ?? '—'}</span>
          <span><Layers3 size={14} />{t('Version', 'Версия')} {isHit(result)?result?.rev??'—':'—'}</span>{result&&!isHit(result)&&result.latest_rev!==undefined&&<span>{t('CAS revision','Ревизия CAS')} {result.latest_rev}</span>}
          <span><FileCode2 size={14} />{bytes(size, locale)}</span>
          {call?.result.rev && call.result.rev !== result?.rev && <span>{t('RPC revision', 'Ревизия RPC')} {call.result.rev}</span>}
          {call && <span>{call.transport} · {call.duration_ms} {t('ms', 'мс')}</span>}
        </div>
        <div className="editor-tabs localizable-tabs">
          <div className="tabs" role="group" aria-label={t("Value display", "Представление значения")}>
            {(['Value', 'Metadata', 'Raw'] as const).map(item => <button key={item} aria-pressed={tab === item} onClick={() => setTab(item)}>{tabNames[item]}</button>)}
          </div>
          {tab === 'Value' && <label><span className="sr-only">{t("Value format", "Формат значения")}</span><select value={format} disabled={busy} onChange={e => {
            const next = formats.find(item => item === e.target.value);
            if (next) { if (edit || !isHit(result)) setFormat(next); else void withAction(() => choose(next, raw)); }
          }}>{formats.map(item => <option key={item} value={item}>{formatName(item)}</option>)}</select></label>}
        </div>
        <div className="editor-area">
          {tab === 'Metadata' && <Details rows={[
            [t("RPC status", "Статус RPC"), call?.transport], [t("Domain status", "Результат операции"), call ? statusText(status, lang) : undefined], [t("Revision", "Ревизия"), result?.rev],
            [t("Latest revision", "Последняя ревизия"), result?.latest_rev], [t("Storage node", "Узел хранения"), call?.result.served_by?.instance ?? result?.served_by?.instance],
            [t("Failover", "Переключение на резерв"), result?.served_by ? (result.served_by.failover ? t("Yes", "Да") : t("No", "Нет")) : '—'],
            [t("Soft expiry", "Мягкий срок истечения"), result?.expires_at], [t("Hard expiry", "Предельный срок хранения"), result?.hard_expires_at],
          ]} />}
          {tab === 'Raw' && <pre className="editor-output">{isHit(result) ? present(raw, 'Hex') : t("No value loaded.", "Значение не загружено.")}</pre>}
          {tab === 'Value' && (edit ? <>
            <textarea className="editor" aria-label={t("Cache value", "Значение в кэше")} placeholder={format === 'JSON' || format === 'Profile' ? '{ }' : t("Enter a value", "Введите значение")} spellCheck={false}
              value={value} onChange={e => setValue(e.target.value)} />
            <div className="row"><label className="expected">{t("Expected revision", "Ожидаемая ревизия")}<input inputMode="numeric" value={expected} placeholder={t("Unconditional", "Без условия")} onChange={e => setExpected(e.target.value)} /></label>
              {(format === 'JSON' || format === 'Profile') && <button disabled={!value || busy} onClick={() => void withAction(async () => { setValue(formatJSON(value)); })}><Braces size={15} />{t("Format JSON", "Форматировать JSON")}</button>}</div>
          </> : isHit(result) ? <CodeValue value={value} json={format === 'JSON' || format === 'Profile'} /> : <div className="editor-empty">
            <Braces size={29} /><strong>{result ? statusText(statusLabel(result.status), lang) : t("No key selected", "Ключ не выбран")}</strong>
            <span>{result ? statusLabel(result.status)==='MISS'&&versions.length>0?t('No current value. Select a retained revision to inspect its history.','Актуального значения нет. Выберите сохранённую ревизию для просмотра истории.'):t("Gateway returned no value for this lookup.", "Шлюз не вернул значение по этому запросу.") : t("Enter a cache key and run GET to inspect its value.", "Введите ключ и нажмите GET, чтобы увидеть значение.")}</span></div>)}
        </div>
        <div className="value-footer row">
          {edit ? <><button className="subtle" disabled={busy || !write || !key} onClick={() => void withAction(put)}><Pencil size={15} />{t("Save value", "Сохранить")}</button>
            <button onClick={() => { setEdit(false); if (isHit(result)) void withAction(() => choose(detect(raw), raw)); }}>{t("Cancel edit", "Отменить")}</button></> :
            <button className="subtle" disabled={!write || !isHit(result)} onClick={() => { setEdit(true); setTab('Value'); setExpected(result?.latest_rev ?? ''); }}><Pencil size={15} />{t("Edit Value", "Редактировать")}</button>}
          <button aria-label={t("Copy value", "Скопировать значение")} disabled={!isHit(result)} onClick={() => void withAction(() => navigator.clipboard.writeText(tab === 'Raw' ? present(raw, 'Hex') : value))}><Clipboard size={15} /></button>
          <button disabled={!isHit(result)} onClick={download}><Download size={15} />{t("Download", "Скачать")}</button>
          <button disabled={busy || !key} onClick={() => void withAction(compare)}><ArrowLeftRight size={15} />{t("Compare Regions", "Сравнить регионы")}</button>
        </div>
      </Panel>
      <aside className="stack data-inspector">
        <Panel title={t("Retained Versions", "Сохранённые ревизии")} icon={<Layers3 size={17} />}>
          {versions.length === 0 ? <Empty>{t("Read a key to see available revisions.", "Прочитайте ключ, чтобы увидеть его ревизии.")}</Empty> : <ul className="version-list">
            {versions.map(item => <li key={item}><button className={item === result?.rev ? 'current' : ''} disabled={busy}
              onClick={() => { setRev(item); void withAction(() => read(active, item)); }}><Layers3 size={15} /><strong>{item}</strong>
              {item === result?.latest_rev && <span className="pill good">{t("Latest", "Последняя")}</span>}</button></li>)}
          </ul>}
          {versions.length > 1 && <div className="panel-body row"><select aria-label={t("Revision to compare", "Ревизия для сравнения")} value={prior} onChange={e => setPrior(e.target.value)}>
            <option value="">{t("Compare with…", "Сравнить с…")}</option>{versions.filter(item => item !== result?.rev).map(item => <option key={item}>{item}</option>)}</select>
          <button disabled={busy || !prior || !isHit(result)} onClick={() => void withAction(compareVersions)}>{t("Compare", "Сравнить")}</button></div>}
        </Panel>
        <Panel title={t("Regional Comparison", "Сравнение регионов")} icon={<ArrowLeftRight size={17} />}>
          {comparison.length === 0 ? <Empty>{t("Compare a key using independent local-only reads.", "Сравните ключ запросами на чтение в каждом регионе без перенаправления.")}</Empty> : <><RegionalComparisonSummary items={comparison} keyName={key}/><ul className="comparison-list">
            {comparison.map(item => <li key={item.region}><div className="comparison-head"><MapPin size={15} /><strong>{item.region}</strong><Badge label={item.error ? 'Unavailable' : statusLabel(item.status)} />
              {item.rev && item.rev !== '0' && <span className="pill">v{item.rev}</span>}</div>
              <details className="region-observation"><summary>{item.error ? t("Read error", "Ошибка чтения") : t("Observation details", "Подробности замера")}</summary><Details rows={item.error ? [[t("Error", "Ошибка"), item.error]] : [
                [t("Revision", "Ревизия"), item.rev], [t("Latest revision", "Последняя ревизия"), item.latest_rev], [t("Size", "Размер"), bytes(item.bytes, locale)], ['SHA-256', item.sha256 ? <code className="break">{item.sha256}</code> : '—'],
                [t("Served by", "Ответил узел"), item.served_by?.instance?<Link to={'/nodes?'+new URLSearchParams({region:item.region,q:item.served_by.instance})}>{item.served_by.instance}</Link>:undefined], [t("Observed", "Время замера"), clock(item.observed, locale)],
              ]} /></details></li>)}
          </ul></>}
        </Panel>
      </aside>
    </div>
    {diff && <Panel className="spaced" title={`${t('Revision', 'Ревизия')} ${diff[0].rev} ↔ ${diff[1].rev}`} icon={<ArrowLeftRight size={17} />}>
      <div className="panel-body"><Badge label={diff[0].data === diff[1].data ? t("Identical bytes", "Байты совпадают") : t("Different bytes", "Байты различаются")} />
        <div className="two-up diff">{diff.map(item => {
          const data = item.data ?? '';
          const type = detect(data);
          return <div key={item.rev}><h3>{t('Revision', 'Ревизия')} {item.rev}</h3><CodeValue value={present(data, type)} json={type === 'JSON'} /></div>;
        })}</div>
      </div>
    </Panel>}
  </>;
}

function CodeValue({ value, json }: { value: string; json?: boolean }) {
  // Pretty-print only the displayed, bounded JSON; preserve the actual bytes
  // and numeric lexemes for copying, editing, exact revisions and downloads.
  const {t}=useI18n();
  const shown=useMemo(()=>{if(!json||value.length>65536)return value;try{return formatJSON(value);}catch{return value;}},[json,value]);
  return <pre className="code-view" tabIndex={0} role="region" aria-label={t('Cached value display','Представление значения кэша')}>{shown.split('\n').map((line, i) => <span key={i} className="code-line">
    <span className="line-number" aria-hidden="true">{i + 1}</span><span>{json ? colorJSON(line) : line}</span>
  </span>)}</pre>;
}
function colorJSON(line: string) {
  return line.split(/("(?:[^"\\]|\\.)*"|\b(?:true|false|null)\b)/g).map((part, i) => {
    const tone = part.startsWith('"') ? (line.split(part)[1]?.trimStart().startsWith(':') ? 'syntax-key' : 'syntax-string') :
      /^(true|false|null)$/.test(part) ? 'syntax-literal' : '';
    return <span key={i} className={tone}>{part}</span>;
  });
}
