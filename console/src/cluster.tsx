import { useRef, useState } from 'react';
import type { PointerEvent } from 'react';
import { Link, useSearchParams } from 'react-router';
import { ArrowLeftRight, Box, CircleCheck, Gauge, Globe2, Layers3, MapPin, Maximize, Minus, Network, Plus, RotateCcw, Server, Timer, X } from 'lucide-react';
import { metric } from './api';
import type { Assignment, Config, Member, Membership, Node, Region, Snapshot } from './api';
import { Activity, Badge, bytes, clock, Details, Empty, GrafanaLink, Heading, health, Panel, Problem, Table } from './ui';

export interface ClusterProps {
  readonly snapshot: Snapshot | undefined;
  readonly config: Config | undefined;
}
export function groupMembers(snapshot: Snapshot | undefined, group: Assignment): Membership | undefined {
  return snapshot?.config?.memberships?.find(item => item.region === group.region &&
    (item.partition_id ?? 0) === (group.partition_id ?? 0) && (!group.group_id || item.group_id === group.group_id));
}
export function memberRole(member: Member | undefined, assignment: Assignment | undefined, node: string): string {
  if (member?.learner) return 'Learner';
  if (member?.outgoing_voter && !member.voter) return 'Outgoing voter';
  if (member?.voter && assignment?.leader_node_id === node) return 'Leader';
  return member?.voter ? 'Follower' : 'Unconfirmed';
}
function groupsFor(snapshot: Snapshot | undefined, region: string): readonly Assignment[] {
  return snapshot?.config?.partitions?.filter(group => group.region === region) ?? [];
}
function nodesFor(snapshot: Snapshot | undefined, region: string): readonly Node[] {
  return snapshot?.config?.nodes?.filter(node => node.region === region) ?? [];
}
function regionRole(region: Region): string {
  return region.role === 'REGION_ROLE_MASTER' ? 'Master' : region.role === 'REGION_ROLE_SLAVE' ? 'Replica' : 'Unspecified';
}
function groupReady(groups: readonly Assignment[]): boolean {
  return groups.length > 0 && groups.every(group => group.readable);
}
function ClusterObservation({ snapshot }: Pick<ClusterProps, 'snapshot'>) {
  if (!snapshot?.control || snapshot.control === 'connected') return null;
  return <Problem>Control Plane {snapshot.control}. {snapshot.config && `Last topology at ${clock(snapshot.topology_at)}.`}</Problem>;
}

function RouteCoverage({ routes, total }: { routes?: Readonly<Record<string, unknown>>; total?: number }) {
  if (total === 0) return <Badge label="No routing map" tone="warn" />;
  if (!routes || total === undefined) return <Badge label="Unobserved" />;
  const count = Object.keys(routes).length;
  return <Badge label={`${count} / ${total}`} tone={count === total ? 'good' : count === 0 ? 'bad' : 'warn'} />;
}

export function OverviewPage({ snapshot, config }: ClusterProps) {
  const topology = snapshot?.config;
  const regions = topology?.regions ?? [];
  const nodes = topology?.nodes;
  const clusterHealth = health(snapshot);
  const rate = Number(metric(snapshot, 'console_rpc_rps')?.value[1] ?? Number.NaN);
  const p95 = Number(metric(snapshot, 'console_rpc_p95')?.value[1] ?? Number.NaN);
  const leaders = topology?.partitions?.filter(group => group.writable && group.leader_node_id) ?? [];
  const store = leaders.map(group => Number(metric(snapshot, 'oracache_storage_accounted_bytes', group.leader_node_id, group.region)?.value[1] ?? Number.NaN));
  const cards = [
    { label: 'Cluster Health', value: clusterHealth, icon: CircleCheck, tone: clusterHealth === 'Healthy' ? 'green' : 'amber' },
    { label: 'Ready Storage Nodes', value: nodes ? `${nodes.filter(node => node.state === 'ready').length} / ${nodes.length}` : '—', icon: Server, tone: '' },
    { label: 'Gateway RPC rate', value: Number.isFinite(rate) ? `${rate.toFixed(2)} req/s` : '—', icon: Gauge, tone: '' },
    { label: 'Gateway p95', value: Number.isFinite(p95) ? `${(p95 * 1000).toFixed(2)} ms` : '—', icon: Timer, tone: '' },
  ];
  return <>
    <Heading title="Cluster Overview" caption="Cluster health, regional availability, and recent activity"
      action={<><Link className="button" to="/data">Data Explorer</Link><Link className="button primary" to="/topology">Open Topology</Link></>} />
    <ClusterObservation snapshot={snapshot} />
    <div className="summary">{cards.map(({ label, value, icon: Icon, tone }) => <div className="summary-card" key={label}>
      <Icon className={tone} size={27} /><div><span>{label}</span><strong className={tone === 'green' ? tone : ''}>{value}</strong></div>
    </div>)}</div>
    <div className="overview-grid">
      <div className="stack">
        <Panel title="Regional availability" icon={<Globe2 size={17} />} action={<Link to="/regions">All regions</Link>}>
          {regions.length === 0 ? <Empty>No observed regions.</Empty> :
            <Table heads={['Region', 'Role', 'Ready nodes', 'Read routes', 'Write routes']}>
              {regions.map(region => {
                const regionalNodes = nodesFor(snapshot, region.region_id);
                const route = snapshot?.routes?.[region.region_id];
                return <tr key={region.region_id}>
                  <td><Link to={`/regions?region=${encodeURIComponent(region.region_id)}`}><strong>{region.region_id}</strong></Link></td>
                  <td>{regionRole(region)}</td>
                  <td>{regionalNodes.filter(node => node.state === 'ready').length} / {regionalNodes.length}</td>
                  <td><RouteCoverage routes={route?.read_routes} total={route?.partition_count} /></td>
                  <td><RouteCoverage routes={route?.write_routes} total={route?.partition_count} />
                    {route?.master_region && route.master_region !== region.region_id && <small>Write to {route.master_region}</small>}
                  </td>
                </tr>;
              })}
            </Table>}
        </Panel>
        <Activity events={snapshot?.events ?? []} compact />
      </div>
      <div className="stack">
        <Panel title="Dependencies" icon={<Server size={17} />}><div className="panel-body"><Details rows={[
          ['Control Plane', <Badge label={snapshot?.control ?? 'Unobserved'} />],
          ['Docker', <Badge label={snapshot?.docker ?? 'Unobserved'} />],
          ['Prometheus', <Badge label={snapshot?.monitoring ?? 'Unobserved'} />],
          ['Grafana', <Badge label={snapshot?.grafana ?? 'Unobserved'} />],
        ]} /></div></Panel>
        <Panel title="Resources" icon={<Layers3 size={17} />}
          action={config?.write_enabled && <Link to="/nodes?add=1">Add Node</Link>}>
          <div className="panel-body"><Details rows={[
            ['Raft groups', topology?.partitions?.length], ['Logical partitions', topology?.partition_count],
            ['Store on writable leaders', store.length > 0 && store.every(Number.isFinite) ? bytes(store.reduce((total, value) => total + value, 0)) : '—'],
            ['Running containers', snapshot?.containers?.filter(container => container.state === 'running').length],
          ]} /></div>
        </Panel>
      </div>
    </div>
  </>;
}

export function TopologyPage({ config, snapshot }: ClusterProps) {
  const [params, setParams] = useSearchParams();
  const active = params.get('node');
  const filter = params.get('region') ?? '';
  const mode = params.get('view') === 'logical' ? 'logical' : 'map';
  const groups = snapshot?.config?.partitions ?? [];
  const selected = active === 'none' ? undefined : active ?? groups.find(group => group.leader_node_id)?.leader_node_id ?? snapshot?.config?.nodes?.[0]?.node_id;
  const set = (key: string, value: string) => setParams(previous => {
    const next = new URLSearchParams(previous);
    if (value) next.set(key, value); else next.delete(key);
    return next;
  });
  return <>
    <Heading title="Cluster Topology"
      caption="Regional Raft groups and cross-region replication"
      action={config?.write_enabled && <Link className="button primary" to="/nodes?add=1"><Plus size={16} />Add Node</Link>} />
    <ClusterObservation snapshot={snapshot} />
    <div className="topology-workspace">
      <section className="panel topology-panel">
        <div className="map-toolbar">
          <div className="segments" aria-label="Topology view">
            <button aria-pressed={mode === 'map'} onClick={() => set('view', '')}><Globe2 size={15} />Geographic Map</button>
            <button aria-pressed={mode === 'logical'} onClick={() => set('view', 'logical')}><Network size={15} />Logical</button>
          </div>
          <label className="map-filter"><span className="sr-only">Filter map by region</span><select value={filter} onChange={e => set('region', e.target.value)}>
            <option value="">All regions</option>
            {snapshot?.config?.regions?.map(region => <option key={region.region_id}>{region.region_id}</option>)}
          </select></label>
        </div>
        {mode === 'map'
          ? <Geographic config={config} snapshot={snapshot} filter={filter} selected={selected} select={id => set('node', id)} />
          : <Logical snapshot={snapshot} filter={filter} selected={selected} select={id => set('node', id)} />}
        <div className="map-legend"><span><i className="dot green" /> Leader</span><span><i className="dot amber" /> Follower</span>
          <span><i className="dot outline" /> Learner</span><span><i className="dash" /> Async replication</span></div>
      </section>
      <aside className="stack topology-inspector">
        <Inspector snapshot={snapshot} config={config} id={selected} close={() => set('node', 'none')} />
      </aside>
    </div>
  </>;
}

function RegionCard({ region, snapshot, selected, select, style }: {
  region: Region; snapshot: Snapshot | undefined; selected: string | undefined;
  select: (id: string) => void; style?: { left: string; top: string };
}) {
  const groups = groupsFor(snapshot, region.region_id);
  const nodes = nodesFor(snapshot, region.region_id);
  return <article className={`map-region ${regionRole(region).toLowerCase()}`} style={style}>
    <header><div><MapPin size={17} /><strong>{region.region_id}</strong></div><span className="pill">{regionRole(region)}</span></header>
    <div className="map-region-meta"><span>{nodes.filter(n => n.state === 'ready').length}/{nodes.length} nodes · {groups.length} {groups.length === 1 ? 'group' : 'groups'}</span>
      <span className={groupReady(groups) ? 'green' : 'amber'}>{groupReady(groups) ? 'Readable' : 'Degraded'}</span></div>
    {groups.slice(0, 4).map(group => {
      const membership = groupMembers(snapshot, group);
      const members = membership?.members?.map(member => member.node_id) ?? group.replica_node_ids ?? [];
      return <div key={group.group_id ?? group.partition_id ?? 0} className="map-group">
        <Link className="partition-chip" to={`/shards?region=${region.region_id}`}>P{group.partition_id ?? 0}</Link>
        {members.slice(0, 6).map(id => {
          const member = membership?.members?.find(item => item.node_id === id);
          const role = memberRole(member, group, id);
          const ready = nodes.find(item => item.node_id === id)?.state === 'ready';
          return <button title={`${id} · ${role} · ${ready ? 'ready' : 'unavailable'}`} key={id}
            className={`node-chip ${selected === id ? 'active' : ''}`} onClick={() => select(id)}>
            <span className={`dot ${!ready ? 'offline' : role === 'Leader' ? 'green' : role === 'Follower' ? 'amber' : 'outline'}`} />{id}
          </button>;
        })}
        {members.length > 6 && <Link to="/nodes">+{members.length - 6}</Link>}
      </div>;
    })}
    {groups.length > 4 && <Link to={`/shards?region=${region.region_id}`}>View all groups</Link>}
  </article>;
}

const coords = (point: readonly [number, number]): readonly [number, number] =>
  [(point[0] + 180) / 360 * 100, (90 - point[1]) / 180 * 100];

function Geographic({ config, snapshot, filter, selected, select }: ClusterProps & {
  filter: string; selected: string | undefined; select: (id: string) => void;
}) {
  const viewport = useRef<HTMLDivElement>(null);
  const [camera, setCamera] = useState({ x: 0, y: 0, zoom: 1 });
  const [activeRegion, setActiveRegion] = useState('');
  const drag = useRef<{ x: number; y: number; panX: number; panY: number }>(undefined);
  const regions = (snapshot?.config?.regions ?? []).filter(region => !filter || region.region_id === filter);
  const raw = regions.flatMap(region => {
    const point = config?.regions.find(entry => entry.id === region.region_id)?.point;
    return point ? [{ region, point: coords(point) }] : [];
  });
  const positions = [...raw].sort((a, b) => a.point[0] - b.point[0]);
  const showAllCards = positions.length <= 2 && positions.every(item => groupsFor(snapshot, item.region.region_id).length < 3);
  const expanded = activeRegion || positions.find(item => nodesFor(snapshot, item.region.region_id).some(node => node.node_id === selected))?.region.region_id
    || positions[0]?.region.region_id;
  const master = positions.find(item => regionRole(item.region) === 'Master');
  const replicationLinks = new Set(snapshot?.metrics?.filter(item => item.metric.console_metric === 'oracache_replication_outbox_limit')
    .map(item => `${item.metric.region}:${item.metric.target_region}`));
  const unmapped = regions.filter(region => !positions.some(item => item.region === region));
  const zoom = (multiplier: number) => setCamera(previous => ({ ...previous, zoom: Math.max(0.75, Math.min(2.75, previous.zoom * multiplier)) }));
  const startDrag = (e: PointerEvent<HTMLDivElement>) => {
    if (e.button !== 0 || !(e.target instanceof Element) || e.target.closest('button, a, article')) return;
    e.currentTarget.setPointerCapture(e.pointerId);
    drag.current = { x: e.clientX, y: e.clientY, panX: camera.x, panY: camera.y };
  };
  const moveDrag = (e: PointerEvent<HTMLDivElement>) => {
    const initial = drag.current;
    if (initial) setCamera(prev => ({ ...prev, x: e.clientX - initial.x + initial.panX, y: e.clientY - initial.y + initial.panY }));
  };
  const fullscreen = () => {
    if (document.fullscreenElement) void document.exitFullscreen().catch(() => undefined);
    else void viewport.current?.requestFullscreen().catch(() => undefined);
  };
  return <>
    <div className="map-viewport" ref={viewport} onPointerDown={startDrag} onPointerMove={moveDrag} tabIndex={0}
      aria-label="Geographic topology. Use arrow keys to pan."
      onKeyDown={e => {
        if (e.target !== e.currentTarget) return;
        const offsets: Readonly<Record<string, readonly [number, number]>> = { ArrowLeft: [24, 0], ArrowRight: [-24, 0], ArrowUp: [0, 24], ArrowDown: [0, -24] };
        const offset = offsets[e.key];
        if (offset) { e.preventDefault(); setCamera(prev => ({ ...prev, x: prev.x + offset[0], y: prev.y + offset[1] })); }
      }}
      onPointerUp={() => { drag.current = undefined; }} onPointerCancel={() => { drag.current = undefined; }}>
      <div className="map-stage" style={{ transform: `translate(${camera.x}px,${camera.y}px) scale(${camera.zoom})` }}>
        <img className="world" src="/world.svg" alt="" draggable={false} />
        <svg className="map-links" viewBox="0 0 100 100" preserveAspectRatio="none" aria-hidden="true">
          <defs><marker id="replica-arrow" orient="auto" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="3" markerHeight="3">
            <polygon points="0 0 8 4 0 8" fill="var(--accent)" />
          </marker></defs>
          {master && positions.filter(item => replicationLinks.has(`${master.region.region_id}:${item.region.region_id}`)).map(item => {
            const [x1, y1] = master.point;
            const [x2, y2] = item.point;
            return <path key={item.region.region_id} markerEnd="url(#replica-arrow)" d={`M ${x1} ${y1} Q ${(x1 + x2) / 2} ${Math.min(y1, y2) - 14} ${x2} ${y2}`} />;
          })}
        </svg>
        {positions.map(({ region, point }, i) => {
          const upper = positions.length === 2 && i === 1;
          const labelX = upper ? point[0] + (point[0] > 70 ? -23 : 22) : point[0];
          const left = Math.max(25, Math.min(75, labelX));
          const top = upper ? 13 : Math.min(56, Math.max(44, point[1] + 8));
          return <div key={region.region_id}>
            <button className="map-pin" aria-label={`Inspect region ${region.region_id}`} title={region.region_id}
              onClick={() => {
                setActiveRegion(region.region_id);
                const node = groupsFor(snapshot, region.region_id).find(group => group.leader_node_id)?.leader_node_id;
                if (node) select(node);
              }} style={{ left: `${point[0]}%`, top: `${point[1]}%` }} />
            {(showAllCards || region.region_id === expanded) &&
              <RegionCard region={region} snapshot={snapshot} selected={selected} select={select} style={{ left: `${left}%`, top: `${top}%` }} />}
          </div>;
        })}
      </div>
      {regions.length === 0 && <div className="map-empty">Waiting for a Control Plane topology</div>}
      <div className="map-controls">
        <button aria-label="Zoom in" onClick={() => zoom(1.2)}><Plus size={17} /></button>
        <button aria-label="Zoom out" onClick={() => zoom(1 / 1.2)}><Minus size={17} /></button>
        <button aria-label="Fit regions" onClick={() => setCamera({ x: 0, y: 0, zoom: 1 })}><RotateCcw size={15} /></button>
        <button aria-label="Toggle fullscreen" onClick={fullscreen}><Maximize size={14} /></button>
      </div>
      <span className="map-caption">Logical locations · illustrative coordinates</span>
    </div>
    {unmapped.length > 0 && <div className="unmapped">{unmapped.map(region =>
      <RegionCard key={region.region_id} region={region} snapshot={snapshot} selected={selected} select={select} />)}</div>}
  </>;
}

function Logical({ snapshot, filter, selected, select }: {
  snapshot: Snapshot | undefined; filter: string; selected: string | undefined; select: (id: string) => void;
}) {
  const regions = (snapshot?.config?.regions ?? []).filter(region => !filter || region.region_id === filter);
  return <div className="logical">
    <div className="logical-top"><div className="graph-service"><Network size={19} /><strong>Control Plane</strong>
      <Badge label={snapshot?.control ?? 'Connecting'} /></div></div>
    <div className="logical-regions">
      {regions.map(region => <div key={region.region_id} className="graph-region">
        <div className="graph-edge">configuration · heartbeat</div>
        <div className="graph-service"><Box size={17} /><strong>{region.region_id} Gateway</strong></div>
        <div className="graph-edge client">client gRPC</div>
        <RegionCard region={region} snapshot={snapshot} selected={selected} select={select} />
        <div className="graph-edge metrics">Prometheus ← Storage HTTP metrics</div>
      </div>)}
    </div>
    <div className="logical-foot"><ArrowLeftRight size={15} /> Replication Sender → Receiver · Raft traffic stays within each region</div>
  </div>;
}
function Inspector({ snapshot, config, id, close }: ClusterProps & { id: string | undefined; close: () => void }) {
  const node = snapshot?.config?.nodes?.find(item => item.node_id === id);
  const membership = snapshot?.config?.memberships?.find(group => group.members?.some(member => member.node_id === id));
  const member = membership?.members?.find(item => item.node_id === id);
  const assignment = snapshot?.config?.partitions?.find(group => group.region === (node?.region ?? membership?.region) &&
    (group.partition_id ?? 0) === (membership?.partition_id ?? 0));
  const region = node?.region ?? membership?.region;
  const container = snapshot?.containers?.find(item => item.node === id || item.service === id);
  const stats = (name: string) => metric(snapshot, name, id, region)?.value[1];
  if (!id || (!node && !member)) return <Panel title="Node Inspector" icon={<Server size={20} />}><Empty>Select a node on the map.</Empty></Panel>;
  const role = memberRole(member, assignment, id);
  return <Panel title={`Node: ${id}`} icon={<Server size={20} />} action={<button className="icon-button bare" aria-label="Close node inspector" onClick={close}><X size={17} /></button>}>
    <div className="panel-body inspector-content">
      <div className="row"><Badge label={role} /><Badge label={node?.state ?? 'Unobserved'} /></div>
      <Details rows={[
        ['Region', region], ['Partition', assignment?.partition_id ?? 0], ['Peer ID', member?.peer_id],
        ['gRPC', <code>{member?.address ?? node?.address ?? '—'}</code>],
        ['Raft', member?.raft_address ? <code title={member.raft_address}>{member.raft_address.replace(/^https?:\/\//, '').replace(/\/raft$/, '')}</code> : undefined],
        ['Membership', membership?.confirmed ? 'Confirmed' : 'Unconfirmed'], ['Raft term', assignment?.observed_term],
        ['Commit / applied', `${stats('oracache_raft_commit_index') ?? '—'} / ${stats('oracache_raft_applied_index') ?? '—'}`],
        ['Store accounted', bytes(stats('oracache_storage_accounted_bytes'))],
      ]} />
      <div className="row inspector-sources">{container && <Badge label={`Docker · ${container.state}`} tone={container.state === 'running' ? 'good' : 'warn'} />}
        <Badge label={stats('up') === '1' ? 'Prometheus · scraped' : stats('up') === '0' ? 'Prometheus · scrape failed' : 'Prometheus · unobserved'} tone={stats('up') === '1' ? 'good' : 'neutral'} /></div>
      <div className="row">{container && <Link className="button" to={`/containers?id=${container.id}`}>Container</Link>}
        <GrafanaLink config={config} region={region} node={id} partition={assignment?.partition_id ?? 0} label="Grafana" /></div>
    </div>
  </Panel>;
}

export function RegionsPage({ snapshot, config, shards = false }: ClusterProps & { shards?: boolean }) {
  const [params] = useSearchParams();
  const selected = params.get('region');
  const regions = (snapshot?.config?.regions ?? []).filter(region => !selected || selected === region.region_id);
  return <><Heading title={shards ? 'Raft Groups' : 'Regions'} caption={shards ? 'Applied membership and routes per regional partition' : 'Regional Gateway endpoints and availability'} />
    {regions.length === 0 && <Empty>No observed regions.</Empty>}
    {regions.map(region => {
      const groups = groupsFor(snapshot, region.region_id);
      const route = snapshot?.routes?.[region.region_id];
      return <Panel className="spaced" key={region.region_id} title={region.region_id} icon={<Globe2 size={17} />}
        action={<div className="row"><Badge label={regionRole(region)} /><GrafanaLink config={config} region={region.region_id} label="Metrics" /></div>}>
        {!shards && <div className="panel-body"><Details rows={[
          ['Gateway', config?.regions.find(item => item.id === region.region_id)?.gateway ?? region.gateway_endpoints?.join(', ')],
          ['Readable groups', groups.filter(group => group.readable).length],
          ['Writable groups', groups.filter(group => group.writable).length],
          ['Routing revision', route?.revision],
          ['Gateway write target', route?.master_region],
        ]} /></div>}
        <Table heads={['Partition / Group', 'Raft leader', 'Apply index', 'Members', 'Routing', 'Source']}>
          {groups.map(group => {
            const membership = groupMembers(snapshot, group);
            return <tr key={group.group_id ?? group.partition_id ?? 0}><td><strong>P{group.partition_id ?? 0}</strong><small>{group.group_id}</small></td>
              <td>{group.leader_node_id ?? '—'}</td><td>{membership?.config_index ?? '—'}</td><td>
                {membership?.members?.map(member => <Link className="inline-node" key={member.peer_id} to={`/topology?node=${encodeURIComponent(member.node_id)}`}>
                  {member.node_id} · {memberRole(member, group, member.node_id)}
                </Link>) ?? '—'}</td>
              <td>{group.readable ? 'Read' : 'Unavailable'}{group.writable && ' / Write'}<small>{route?.read_routes?.[group.partition_id ?? 0]?.Address}</small></td>
              <td><Badge label={membership?.joint ? 'Joint' : membership?.confirmed ? 'Confirmed' : 'Unconfirmed'} /></td></tr>;
          })}
        </Table>
      </Panel>;
    })}
  </>;
}
