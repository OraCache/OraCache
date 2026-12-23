import { useState } from 'react';
import { Link, useSearchParams } from 'react-router';
import { Box, Cable, Clipboard, Layers3, Network, Pause, Play, RefreshCw, Terminal } from 'lucide-react';
import { useQuery } from './api';
import type { Container } from './api';
import type { ClusterProps } from './cluster';
import { Badge, bytes, clock, Details, Empty, Heading, Panel, Problem, Table } from './ui';

interface Inspection {
  readonly state: { readonly StartedAt: string; readonly ExitCode: number; readonly OOMKilled: boolean };
  readonly networks: Readonly<Record<string, { readonly IPAddress: string; readonly Aliases: readonly string[] | null }>>;
  readonly ports: Readonly<Record<string, readonly { readonly HostIP: string; readonly HostPort: string }[] | null>> | null;
  readonly cpu_nanos: number;
  readonly memory_limit: number;
  readonly restart: string;
  readonly mounts: readonly { readonly Type: string; readonly Name: string; readonly Destination: string; readonly RW: boolean }[] | null;
}
interface Stats { readonly memory_bytes: number; readonly memory_limit: number; readonly cpu_percent: number | null; readonly processes: number; }
interface NetworkResource { readonly Id: string; readonly Name: string; readonly Driver: string; readonly Scope: string; readonly Internal: boolean; readonly IPAM: { readonly Config: readonly { readonly Subnet: string; readonly Gateway: string }[] }; }
interface VolumeResource { readonly Name: string; readonly Driver: string; readonly Scope: string; readonly CreatedAt: string; }
interface LogLine { readonly stream: string; readonly text: string; }

function category(item: Container): string {
  if (item.managed || /^[ab]-\d+$/.test(item.service)) return 'Storage Node';
  if (item.service.startsWith('api-gateway')) return 'API Gateway';
  if (item.service === 'cp-api') return 'Control Plane';
  if (item.service === 'prometheus') return 'Prometheus';
  if (item.service === 'grafana') return 'Grafana';
  if (item.service.includes('grpcui')) return 'grpcui';
  if (item.service.includes('provisioner')) return 'Docker Provisioner';
  if (item.service.includes('console')) return 'Console Backend';
  return item.service || 'Unclassified';
}
const modules: Readonly<Record<string, readonly string[]>> = {
  'Storage Node': ['gRPC cache service', 'Raft transport and membership', 'Versioned Store', 'Embedded CP Agent', 'Replication Sender or Receiver'],
  'API Gateway': ['CacheGateway gRPC', 'MembershipAdmin forwarding', 'Control Plane poller', 'Regional routing map'],
  'Control Plane': ['GetConfig and ReportHeartbeat', 'StateStore', 'Storage discovery endpoint'],
  'Prometheus': ['HTTP Service Discovery', 'Scrape engine and recording rules'],
  'Grafana': ['OraCache dashboards', 'Prometheus datasource'],
  'Console Backend': ['HTTP API and web assets', 'Lifecycle Controller'],
  'Docker Provisioner': ['Unix socket adapter', 'Scoped inventory and node templates'],
  'grpcui': ['Upstream gRPC browser', 'Static OraCache descriptors'],
};

export function InfrastructurePage({ snapshot }: ClusterProps) {
  const [params, setParams] = useSearchParams();
  const tab = params.get('tab') ?? 'containers';
  const id = params.get('id') ?? '';
  const [filter, setFilter] = useState('');
  const containers = snapshot?.containers ?? [];
  const selected = containers.find(container => container.id === id);
  const networks = useQuery<readonly NetworkResource[]>(tab === 'networks' ? '/infrastructure/networks' : undefined, 8000);
  const volumes = useQuery<readonly VolumeResource[] | null>(tab === 'volumes' ? '/infrastructure/volumes' : undefined, 8000);
  return <>
    <Heading title="Infrastructure Explorer" caption="Project-scoped inventory from Docker Engine" icon={<Box size={26} />} />
    <div className="segments section-tabs" aria-label="Infrastructure views">{['containers', 'networks', 'volumes'].map(item =>
      <button aria-pressed={item === tab} key={item} onClick={() => setParams(item === 'containers' ? {} : { tab: item })}>{item}</button>)}</div>
    {snapshot?.docker !== 'connected' && <Problem>Docker {snapshot?.docker ?? 'connecting'}.</Problem>}
    {tab === 'networks' ? <Panel title="Networks"><Table heads={['Name', 'Driver', 'Scope', 'Subnets', 'Internet access']}>
      {networks.data?.map(item => <tr key={item.Id}><td>{item.Name}</td><td>{item.Driver}</td><td>{item.Scope}</td><td>{item.IPAM.Config?.map(entry => entry.Subnet).join(', ')}</td><td>{item.Internal ? 'Internal' : 'External routing enabled'}</td></tr>)}
    </Table>{networks.error && <Problem>{networks.error}</Problem>}</Panel> : tab === 'volumes' ? <Panel title="Volumes">
      <Table heads={['Name', 'Driver', 'Scope', 'Created']}>{volumes.data?.map(item => <tr key={item.Name}><td>{item.Name}</td><td>{item.Driver}</td><td>{item.Scope}</td><td>{item.CreatedAt}</td></tr>)}</Table>
      {!volumes.data?.length && <Empty>{volumes.error || 'No project volumes reported.'}</Empty>}
    </Panel> : <div className={selected ? 'inventory-layout' : ''}>
      <Panel title={`Containers (${containers.length})`} icon={<Box size={17} />} action={<input aria-label="Filter containers" placeholder="Filter containers" value={filter} onChange={e => setFilter(e.target.value)} />}>
        {containers.length === 0 ? <Empty>No containers reported.</Empty> : <Table heads={['Name / Service', 'State', 'Ports', 'Networks']}>
          {containers.filter(item => `${item.name} ${category(item)}`.toLowerCase().includes(filter.toLowerCase())).map(item =>
            <tr key={item.id} className={item.id === id ? 'selected-row' : ''}><td><button className="link-button" onClick={() => setParams({ id: item.id })}>{item.name}</button>
              <small>{category(item)}{item.managed && ' · managed'}</small></td><td><Badge label={item.state} /><small>{item.status}</small></td>
              <td className="mono">{item.ports?.join(', ') || '—'}</td><td>{item.networks?.join(', ') || '—'}</td></tr>)}</Table>}
      </Panel>
      {selected && <ContainerInspector item={selected} close={() => setParams({})} />}
    </div>}
  </>;
}

function ContainerInspector({ item, close }: { item: Container; close: () => void }) {
  const target = `/infrastructure/containers/${item.id}`;
  const inspection = useQuery<Inspection>(target + '/inspect', 10000);
  const stats = useQuery<Stats>(item.state === 'running' ? target + '/stats' : undefined, 12000);
  const detail = inspection.data;
  return <Panel title="Container Inspector" action={<button onClick={close}>Close</button>}>
    <div className="panel-body"><strong className="break">{item.name}</strong><Details rows={[
      ['Image', item.image], ['Process state', <Badge label={item.state} />], ['Started', clock(detail?.state.StartedAt)],
      ['Exit code', detail?.state.ExitCode], ['Restart policy', detail?.restart], ['CPU', stats.data?.cpu_percent == null ? undefined : `${stats.data.cpu_percent.toFixed(2)}%`],
      ['Memory used', bytes(stats.data?.memory_bytes)], ['Container memory cap', detail?.memory_limit ? bytes(detail.memory_limit) : 'Not set'],
      ['Process count', stats.data?.processes], ['Networks', detail && Object.entries(detail.networks).map(([name, net]) => <div key={name}>{name} · {net.IPAddress || 'no address'}</div>)],
      ['Bindings', detail?.ports && Object.entries(detail.ports).map(([name, bindings]) => <div key={name}>{name} {bindings?.map(binding => `→ ${binding.HostIP}:${binding.HostPort}`).join(', ')}</div>)],
      ['Volumes', detail?.mounts?.map(entry => <div key={entry.Destination}>{entry.Name || entry.Type} → {entry.Destination} ({entry.RW ? 'rw' : 'ro'})</div>)],
      ['Modules', modules[category(item)]?.join(', ')],
    ]} />
    {(inspection.error || stats.error) && <Problem>{inspection.error || stats.error}</Problem>}
    <Link className="button subtle" to={`/logs?id=${item.id}`}><Terminal size={15} />View Logs</Link></div>
  </Panel>;
}

export function LogsPage({ snapshot }: ClusterProps) {
  const [params, setParams] = useSearchParams();
  const [tail, setTail] = useState('150');
  const [stream, setStream] = useState('');
  const [live, setLive] = useState(false);
  const [query, setQuery] = useState('');
  const [level, setLevel] = useState('');
  const [format, setFormat] = useState(false);
  const [clipboard, setClipboard] = useState('');
  const containers = snapshot?.containers ?? [];
  const id = params.get('id') ?? containers[0]?.id ?? '';
  const logs = useQuery<readonly LogLine[]>(id ? `/infrastructure/containers/${id}/logs?tail=${tail}&stream=${stream}` : undefined, live ? 3000 : 0);
  const filtered = (logs.data ?? []).filter(line => line.text.toLowerCase().includes(query.toLowerCase()) &&
    (!level || line.text.includes(`"level":"${level}"`)));
  const display = (line: string): string => {
    if (!format) return line;
    const start = line.indexOf('{');
    if (start === -1) return line;
    try { return line.slice(0, start) + '\n' + JSON.stringify(JSON.parse(line.slice(start)), null, 2) + '\n'; } catch { return line; }
  };
  return <>
    <Heading title="Container Logs" caption="Bounded stdout and stderr from Docker Engine" icon={<Terminal size={24} />} />
    <Panel title="Log viewer" action={<div className="row"><button onClick={() => setLive(!live)}>{live ? <Pause size={15} /> : <Play size={15} />}{live ? 'Pause' : 'Live tail'}</button>
      <button aria-label="Reload logs" onClick={logs.refresh}><RefreshCw size={15} /></button>
      <button onClick={() => { void navigator.clipboard.writeText(filtered.map(line => line.text).join('')).then(() => setClipboard('Copied'), () => setClipboard('Copy failed')); }} disabled={filtered.length === 0}><Clipboard size={15} />Copy</button>
      <span className="muted" role="status">{clipboard}</span></div>}>
      <div className="log-toolbar">
        <label>Container<select value={id} onChange={e => { setParams({ id: e.target.value }); setClipboard(''); }}>
          {containers.length === 0 && <option value="">No containers</option>}{containers.map(item => <option key={item.id} value={item.id}>{item.name}</option>)}</select></label>
        <label>Tail<select value={tail} onChange={e => setTail(e.target.value)}>{['50', '150', '300', '500'].map(n => <option key={n}>{n}</option>)}</select></label>
        <label>Stream<select value={stream} onChange={e => setStream(e.target.value)}><option value="">Both</option><option>stdout</option><option>stderr</option></select></label>
        <label>Level<select value={level} onChange={e => setLevel(e.target.value)}><option value="">All</option>{['DEBUG','INFO','WARN','ERROR'].map(value => <option key={value}>{value}</option>)}</select></label>
        <label className="grow">Find in logs<input placeholder="Filter loaded lines" value={query} onChange={e => setQuery(e.target.value)} /></label>
        <label className="checkbox"><input type="checkbox" checked={format} onChange={e => setFormat(e.target.checked)} />Format JSON</label>
      </div>
      {logs.error ? <Problem>{logs.error}</Problem> : <pre className="logs" aria-label="Container log output">
        {filtered.length === 0 ? 'No matching log lines.' : filtered.map((line, index) => <span key={index} className={`log-line ${line.stream}`}><small>{line.stream}</small>{display(line.text)}</span>)}
      </pre>}
    </Panel>
  </>;
}

export function ServicesPage({ snapshot }: ClusterProps) {
  const observed = snapshot?.containers ?? [];
  return <>
    <Heading title="Services & Components" caption="OraCache architecture and observed Docker processes" icon={<Network size={25} />} />
    <div className="architecture-flow">
      <Link to="/regions"><Cable size={20} />Regional Gateways</Link><span>gRPC</span><Link to="/nodes"><Layers3 size={20} />Storage Nodes</Link>
      <span>regional Raft</span><Link to="/replication"><Network size={20} />Async replication</Link>
    </div>
    <div className="service-grid">
      {Object.entries(modules).map(([name, parts]) => <Panel key={name} title={name} icon={<Box size={17} />}>
        <div className="panel-body">
          <ul className="module-list">{parts.map(part => <li key={part}>{part}</li>)}</ul>
          <div className="muted">Observed containers</div>
          <div className="row">{observed.filter(item => category(item) === name).map(item => <Link className="button" key={item.id} to={`/containers?id=${item.id}`}>{item.service} <Badge label={item.state} /></Link>)}</div>
          {observed.every(item => category(item) !== name) && <small className="muted">No matching process observed.</small>}
        </div>
      </Panel>)}
    </div>
  </>;
}
