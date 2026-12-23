import { useRef, useState } from 'react';
import { ArrowLeftRight, Braces, Clipboard, Database, Download, FileCode2, KeyRound, Layers3, MapPin, Pencil, Play, Plus, Search, Trash2 } from 'lucide-react';
import type { ClusterProps } from './cluster';
import { ApiError, message, send } from './api';
import { Badge, bytes, clock, Details, Empty, Heading, Panel, Problem } from './ui';
import { decodeBase64, detect, encodeValue, formatJSON, present, revision } from './value';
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
interface Comparison {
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
const formats: readonly Format[] = ['JSON', 'Text', 'Base64', 'Hex', 'Profile'];

export function DataPage({ config }: ClusterProps) {
  const [regionValue, setRegion] = useState('');
  const region = regionValue || config?.regions[0]?.id || '';
  const [key, setKey] = useState('');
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

  const withAction = async (action: () => Promise<void>): Promise<void> => {
    setError('');
    setBusy(true);
    try { await action(); }
    catch (issue) {
      const suffix = issue instanceof ApiError && issue.transport ? ` · ${issue.transport} · ${issue.duration ?? 0} ms` : '';
      setError(message(issue) + suffix);
    }
    finally { setBusy(false); }
  };
  const invoke = (method: string, body: unknown): Promise<Call> => send(`/data/${method}?region=${encodeURIComponent(region)}`, body);
  const remember = (item: string) => setKnown(old => [item, ...old.filter(previous => previous !== item)].slice(0, 80));
  const clear = () => {
    setResult(undefined); setCall(undefined); setVersions([]); setComparison([]); setDiff(undefined); setPrior('');
  };
  const choose = async (next: Format, data: string): Promise<void> => {
    const output = next === 'Profile' ? await send<{ shown: string }>('/profile/decode', { data }) : { shown: present(data, next) };
    setValue(output.shown); setFormat(next);
  };
  const read = async (selected: string, selectedRev = rev): Promise<void> => {
    const normalized = selected;
    if (!normalized) throw new Error('Enter a cache key.');
    if (active !== normalized) clear();
    setKey(normalized); setActive(normalized); setEdit(false); setTab('Value');
    const next = await invoke('get', { key: normalized, rev: revision(selectedRev || '0'), include_retained_revs: true });
    const response = next.result;
    remember(normalized); setCall(next); setResult(response);
    if (response.retained_revs) setVersions(response.retained_revs);
    else if (statusLabel(response.status) === 'MISS') setVersions([]);
    else setVersions([...(new Set([response.latest_rev, response.rev].filter((item): item is string => item !== undefined)))]);
    if (isHit(response)) await choose(detect(response.data ?? ''), response.data ?? '');
    else setValue('');
  };
  const put = async (): Promise<void> => {
    const target = key;
    if (!target) throw new Error('Enter a cache key.');
    const data = format === 'Profile' ? (await send<{ data: string }>('/profile/encode', { shown: value })).data : encodeValue(value, format);
    const next = await invoke('put', { key: target, data, ...(expected ? { expected_rev: revision(expected) } : {}) });
    setCall(next);
    if (statusLabel(next.result.status) === 'OK') {
      setRev('');
      try { await read(target, ''); }
      finally { setCall(next); setEdit(false); }
    }
  };
  const remove = async (): Promise<void> => {
    const target = key;
    const selected = revision(rev || '0');
    const next = await invoke('delete', { key: target, rev: selected });
    setCall(next);
    try { await read(target, ''); }
    finally { setRev(''); setCall(next); }
  };
  const compare = async (): Promise<void> => {
    const target = key;
    if (!target) throw new Error('Enter a cache key.');
    setComparison(await send<readonly Comparison[]>('/compare', { key: target }));
  };
  const compareVersions = async (): Promise<void> => {
    if (!isHit(result)) return;
    const { result: second } = await invoke('get', { key: active, rev: revision(prior) });
    if (!isHit(second)) throw new Error(`Revision ${prior} returned ${statusLabel(second.status)}.`);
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
  };
  const batchRun = (method: 'batch-get' | 'batch-put') => withAction(async () => {
    const items: unknown = JSON.parse(batchInput);
    if (!Array.isArray(items)) throw new Error('Enter a JSON array of RPC request items.');
    const next = await invoke(method, { items });
    setBatchOutput(JSON.stringify(next, null, 2));
  });

  return <>
    <Heading icon={<Database size={28} />} title="Data Explorer" caption="Inspect cached bytes, retained revisions and regional responses"
      action={<button onClick={() => setBatch(!batch)}><Layers3 size={16} />{batch ? 'Close Batch' : 'Batch operations'}</button>} />
    <form className="data-toolbar" onSubmit={e => { e.preventDefault(); void withAction(() => read(key)); }}>
      <label>Region<select value={region} disabled={busy} onChange={e => { setRegion(e.target.value); clear(); setValue(''); setEdit(false); }}>
        {config?.regions.map(item => <option key={item.id}>{item.id}</option>)}</select></label>
      <label className="key-field">Cache key<div className="search-input"><Search size={17} /><input ref={input} placeholder="Enter a key, e.g. profile:42" value={key} onChange={e => changeKey(e.target.value)} disabled={busy} /></div></label>
      <label className="rev-field">Revision<input inputMode="numeric" placeholder="Latest" value={rev} onChange={e => setRev(e.target.value)} disabled={busy} /></label>
      <div className="row data-actions">
        <button type="button" className="primary" disabled={busy || !write} onClick={() => { clear(); setKey(''); setActive(''); setValue(''); setExpected('0'); setRev(''); setEdit(true); setTab('Value'); input.current?.focus(); }}><Plus size={17} />Create Key</button>
        <button type="submit" disabled={busy || !region || !key}><Play size={15} />GET</button>
        <button type="button" disabled={busy || !write || !key} onClick={() => {
          if (!edit) { setEdit(true); setTab('Value'); }
          else void withAction(put);
        }}><Pencil size={15} />PUT</button>
        <button type="button" className="danger" disabled={busy || !write || !key} onClick={() => {
          if (window.confirm(rev && rev !== '0' ? `Delete revision ${rev} for this key?` : 'Delete every revision of this key?')) void withAction(remove);
        }}><Trash2 size={15} />DELETE</button>
      </div>
    </form>
    {!write && <div className="quiet-banner">Read-only connection · writes are disabled on the server.</div>}
    {error && <Problem>{error}</Problem>}
    {batch && <Panel className="spaced" title="Batch operations" icon={<Layers3 size={18} />}><div className="panel-body">
      <p className="muted">JSON array, up to 100 request items. Use strings for revisions and Base64 for data.</p>
      <textarea className="editor" aria-label="Batch JSON request" value={batchInput} onChange={e => setBatchInput(e.target.value)} />
      <div className="row"><button disabled={busy || !region} onClick={() => void batchRun('batch-get')}>BatchGet</button>
        <button disabled={busy || !write || !region} onClick={() => { if (window.confirm('Write the batch to the cache?')) void batchRun('batch-put'); }}>BatchPut</button></div>
      {batchOutput && <pre className="editor-output">{batchOutput}</pre>}
    </div></Panel>}
    <div className="data-workspace">
      <Panel title="Session Keys" icon={<KeyRound size={17} />} className="keys-panel">
        <div className="key-filter"><input aria-label="Filter known keys by prefix" placeholder="Filter by prefix" value={prefix} onChange={e => setPrefix(e.target.value)} /></div>
        {known.length === 0 ? <Empty>Open a key to begin. Cluster-wide scanning is unavailable.</Empty> : <ul className="key-list">
          {known.filter(item => item.startsWith(prefix)).map(item => <li key={item}><button disabled={busy} className={item === active ? 'current' : ''} onClick={() => { setRev(''); void withAction(() => read(item, '')); }}><KeyRound size={16} />{item}</button></li>)}
        </ul>}
        {known.length > 0 && <div className="panel-note">Keys accessed in this session</div>}
      </Panel>
      <Panel title={active || (edit ? 'New cache value' : 'Value workspace')} icon={<KeyRound size={19} />}
        action={call && <Badge label={status} />} className="value-panel">
        <div className="value-meta">
          <span><MapPin size={14} />{result?.served_by?.region ?? region ?? '—'}</span>
          <span><Layers3 size={14} />Version {result?.rev ?? '—'}</span>
          <span><FileCode2 size={14} />{bytes(size)}</span>
          {call?.result.rev && call.result.rev !== result?.rev && <span>RPC revision {call.result.rev}</span>}
          {call && <span>{call.transport} · {call.duration_ms} ms</span>}
        </div>
        <div className="editor-tabs">
          <div className="tabs" role="group" aria-label="Value display">
            {(['Value', 'Metadata', 'Raw'] as const).map(item => <button key={item} aria-pressed={tab === item} onClick={() => setTab(item)}>{item}</button>)}
          </div>
          {tab === 'Value' && <label><span className="sr-only">Value format</span><select value={format} disabled={busy} onChange={e => {
            const next = formats.find(item => item === e.target.value);
            if (next) { if (edit || !isHit(result)) setFormat(next); else void withAction(() => choose(next, raw)); }
          }}>{formats.map(item => <option key={item}>{item}</option>)}</select></label>}
        </div>
        <div className="editor-area">
          {tab === 'Metadata' && <Details rows={[
            ['RPC status', call?.transport], ['Domain status', call ? status : undefined], ['Revision', result?.rev],
            ['Latest revision', result?.latest_rev], ['Storage node', call?.result.served_by?.instance ?? result?.served_by?.instance],
            ['Failover', result?.served_by ? (result.served_by.failover ? 'Yes' : 'No') : '—'],
            ['Soft expiry', result?.expires_at], ['Hard expiry', result?.hard_expires_at],
          ]} />}
          {tab === 'Raw' && <pre className="editor-output">{isHit(result) ? present(raw, 'Hex') : 'No value loaded.'}</pre>}
          {tab === 'Value' && (edit ? <>
            <textarea className="editor" aria-label="Cache value" placeholder={format === 'JSON' || format === 'Profile' ? '{ }' : 'Enter a value'} spellCheck={false}
              value={value} onChange={e => setValue(e.target.value)} />
            <div className="row"><label className="expected">Expected revision<input inputMode="numeric" value={expected} placeholder="Unconditional" onChange={e => setExpected(e.target.value)} /></label>
              {(format === 'JSON' || format === 'Profile') && <button disabled={!value || busy} onClick={() => void withAction(async () => { setValue(formatJSON(value)); })}><Braces size={15} />Format JSON</button>}</div>
          </> : isHit(result) ? <CodeValue value={value} json={format === 'JSON' || format === 'Profile'} /> : <div className="editor-empty">
            <Braces size={29} /><strong>{result ? statusLabel(result.status) : 'No key selected'}</strong>
            <span>{result ? 'Gateway returned no value for this lookup.' : 'Enter a cache key and run GET to inspect its value.'}</span></div>)}
        </div>
        <div className="value-footer row">
          {edit ? <><button className="subtle" disabled={busy || !write || !key} onClick={() => void withAction(put)}><Pencil size={15} />Save value</button>
            <button onClick={() => { setEdit(false); if (isHit(result)) void withAction(() => choose(detect(raw), raw)); }}>Cancel edit</button></> :
            <button className="subtle" disabled={!write || !isHit(result)} onClick={() => { setEdit(true); setTab('Value'); setExpected(result?.latest_rev ?? ''); }}><Pencil size={15} />Edit Value</button>}
          <button aria-label="Copy value" disabled={!isHit(result)} onClick={() => void withAction(() => navigator.clipboard.writeText(tab === 'Raw' ? present(raw, 'Hex') : value))}><Clipboard size={15} /></button>
          <button disabled={!isHit(result)} onClick={download}><Download size={15} />Download</button>
          <button disabled={busy || !key} onClick={() => void withAction(compare)}><ArrowLeftRight size={15} />Compare Regions</button>
        </div>
      </Panel>
      <aside className="stack data-inspector">
        <Panel title="Retained Versions" icon={<Layers3 size={17} />}>
          {versions.length === 0 ? <Empty>Read a key to see available revisions.</Empty> : <ul className="version-list">
            {versions.map(item => <li key={item}><button className={item === result?.rev ? 'current' : ''} disabled={busy}
              onClick={() => { setRev(item); void withAction(() => read(active, item)); }}><Layers3 size={15} /><strong>{item}</strong>
              {item === result?.latest_rev && <span className="pill good">Latest</span>}</button></li>)}
          </ul>}
          {versions.length > 1 && <div className="panel-body row"><select aria-label="Revision to compare" value={prior} onChange={e => setPrior(e.target.value)}>
            <option value="">Compare with…</option>{versions.filter(item => item !== result?.rev).map(item => <option key={item}>{item}</option>)}</select>
          <button disabled={busy || !prior || !isHit(result)} onClick={() => void withAction(compareVersions)}>Compare</button></div>}
        </Panel>
        <Panel title="Regional Comparison" icon={<ArrowLeftRight size={17} />}>
          {comparison.length === 0 ? <Empty>Compare a key using independent local-only reads.</Empty> : <ul className="comparison-list">
            {comparison.map(item => <li key={item.region}><div className="comparison-head"><MapPin size={15} /><strong>{item.region}</strong><Badge label={item.error ? 'Unavailable' : statusLabel(item.status)} />
              {item.latest_rev && item.latest_rev !== '0' && <span className="pill">v{item.latest_rev}</span>}</div>
              <details className="region-observation"><summary>{item.error ? 'Read error' : 'Observation details'}</summary><Details rows={item.error ? [['Error', item.error]] : [
                ['Revision', item.latest_rev ?? item.rev], ['Size', bytes(item.bytes)], ['SHA-256', item.sha256 ? <code title={item.sha256}>{item.sha256.slice(0, 12)}…</code> : '—'],
                ['Served by', item.served_by?.instance], ['Observed', clock(item.observed)],
              ]} /></details></li>)}
          </ul>}
        </Panel>
      </aside>
    </div>
    {diff && <Panel className="spaced" title={`Revision ${diff[0].rev} ↔ ${diff[1].rev}`} icon={<ArrowLeftRight size={17} />}>
      <div className="panel-body"><Badge label={diff[0].data === diff[1].data ? 'Identical bytes' : 'Different bytes'} />
        <div className="two-up diff">{diff.map(item => {
          const data = item.data ?? '';
          const type = detect(data);
          return <div key={item.rev}><h3>Revision {item.rev}</h3><CodeValue value={present(data, type)} json={type === 'JSON'} /></div>;
        })}</div>
      </div>
    </Panel>}
  </>;
}

function CodeValue({ value, json }: { value: string; json?: boolean }) {
  return <pre className="code-view">{value.split('\n').map((line, i) => <span key={i} className="code-line">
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
