import { Link } from 'react-router';
import { ArrowRight, ChartNoAxesCombined, CodeXml, Database, ExternalLink, Settings } from 'lucide-react';
import type { ClusterProps } from './cluster';
import { metric } from './api';
import { Badge, clock, Details, Empty, GrafanaLink, Heading, Panel, Problem, Table } from './ui';

export function ReplicationPage({ snapshot, config }: ClusterProps) {
  const discovered = snapshot?.metrics?.filter(item => item.metric.console_metric === 'oracache_replication_outbox_limit') ?? [];
  const links = Array.from(new Map(discovered.map(item => [`${item.metric.region}:${item.metric.target_region}:${item.metric.partition}`, item])).values());
  return <>
    <Heading title="Cross-region Replication" caption="Asynchronous delivery and confirmed outbox samples" action={<Link className="button subtle" to="/data">Compare a key<ArrowRight size={15} /></Link>} />
    {snapshot?.monitoring !== 'connected' && <Problem>Prometheus {snapshot?.monitoring ?? 'connecting'}.</Problem>}
    {!links.length && <Empty>No replication series available.</Empty>}
    {links.map(item => {
      const { region, target_region: target, partition } = item.metric;
      const group = snapshot?.config?.partitions?.find(entry => entry.region === region && (entry.partition_id ?? 0) === Number(partition));
      const destination = snapshot?.config?.partitions?.find(entry => entry.region === target && (entry.partition_id ?? 0) === Number(partition));
      const leader = snapshot?.control === 'connected' && group?.readable ? group.leader_node_id : undefined;
      const pending = leader ? metric(snapshot, 'oracache_replication_outbox_pending', leader, region)?.value[1] : undefined;
      const limit = leader ? metric(snapshot, 'oracache_replication_outbox_limit', leader, region)?.value[1] : undefined;
      return <Panel className="spaced" key={`${region}:${target}:${partition}`} title={`${region} → ${target} · P${partition}`} icon={<ArrowRight size={17} />}
        action={<GrafanaLink config={config} region={region} partition={Number(partition)} label="Open metrics" />}>
        <div className="panel-body"><Details rows={[
          ['Source leader', leader], ['Destination leader', destination?.leader_node_id],
          ['Destination route', destination?.readable ? 'Readable' : 'Unavailable'],
          ['Pending changes', pending], ['Outbox limit', limit], ['Observed sample', clock(snapshot?.at)],
        ]} />
        {limit && pending && <progress value={Number(pending)} max={Number(limit)} aria-label="Replication outbox occupancy" />}
        <div className="panel-note">Pending changes are measured on the source leader. Compare a specific key to verify its regional delivery.</div></div>
      </Panel>;
    })}
  </>;
}

export function GrafanaPage({ snapshot, config }: ClusterProps) {
  return <><Heading title="Grafana" caption="Operational dashboards and historical metrics" icon={<ChartNoAxesCombined size={26} />} action={<GrafanaLink config={config} />} />
    <Panel title="Monitoring connections"><div className="panel-body">
      <Details rows={[
        ['Prometheus', <Badge label={snapshot?.monitoring ?? 'Connecting'} />],
        ['Grafana', <Badge label={snapshot?.grafana ?? 'Connecting'} />],
        ['Dashboard', 'OraCache MVP'], ['Regional dashboard', 'Raft Inspector'],
      ]} />
      <div className="row">{config?.regions.map(item => <GrafanaLink key={item.id} config={config} region={item.id} label={item.id} />)}</div>
    </div></Panel></>;
}

export function GRPCPage({ config, documentation = false }: ClusterProps & { documentation?: boolean }) {
  return <>
    <Heading title={documentation ? 'API Documentation' : 'gRPC API Explorer'} icon={<CodeXml size={25} />}
      caption={documentation ? 'Schemas and consistency contracts used by the console' : 'Inspect and call the actual regional Gateway with upstream grpcui'} />
    {documentation ? <Panel title="OraCache protocols"><Table heads={['Service', 'Operations', 'Contract']}>
      <tr><td>gateway.v1.CacheGateway</td><td>Get, Put, Delete, BatchGet, BatchPut</td><td>Values are opaque bytes. Revisions are assigned by the master and transported as strings in JSON.</td></tr>
      <tr><td>membership.v1.MembershipAdmin</td><td>GetMembership, ChangeMembership</td><td>Membership changes apply in the selected regional group and use a stable operation ID.</td></tr>
      <tr><td>controlplane.v1.ControlPlaneAPI</td><td>GetConfig, ReportHeartbeat</td><td>The console reads live-view using GetConfig. Storage Nodes send heartbeats through their CP Agents.</td></tr>
    </Table><div className="panel-body"><Link to="/grpc" className="button">Open regional descriptors<ArrowRight size={16} /></Link></div></Panel> :
      <div className="two-up">{config?.regions.map(region => <Panel key={region.id} title={region.id} icon={<CodeXml size={18} />}>
        <div className="panel-body"><Details rows={[[ 'Gateway endpoint', <code>{region.gateway}</code> ], ['Methods', config.write_enabled ? 'Get, Put, Delete, BatchGet, BatchPut, GetMembership' : 'Get, BatchGet, GetMembership']]} />
          <div className="row">{region.grpcui ? <a className="button subtle" target="_blank" rel="noreferrer" href={`/grpcui/${region.id}/`}>Open gRPC UI<ExternalLink size={15} /></a> : <Badge label="Unconfigured" />}
            <Link className="button" to="/api-docs">API Documentation</Link></div>
        </div>
      </Panel>)}</div>}
  </>;
}

export type Theme = 'dark' | 'light' | 'system';
export function SettingsPage({ config, theme, changeTheme, profiles = false }: ClusterProps & {
  theme: Theme; changeTheme: (value: Theme) => void; profiles?: boolean;
}) {
  return <><Heading title={profiles ? 'Connection Profiles' : 'Settings'} icon={<Settings size={24} />}
    caption={profiles ? 'Server-configured endpoints for this console instance' : 'Display preferences and local connection capabilities'} />
    {!profiles && <Panel title="Appearance" className="spaced"><div className="panel-body"><div className="segments" role="group" aria-label="Theme">
      {(['dark', 'light', 'system'] as const).map(item => <button key={item} aria-pressed={theme === item} onClick={() => changeTheme(item)}>{item}</button>)}
    </div></div></Panel>}
    <Panel title={config?.profile ?? 'Connection'} icon={<Database size={17} />}><div className="panel-body">
      <Details rows={[
        ['Console version', config?.version], ['Cache and membership mutations', config ? config.write_enabled ? 'Enabled' : 'Read only' : undefined],
        ['Docker mutations', config ? config.docker_writes ? 'Enabled' : 'Disabled' : undefined],
        ['Project network', config?.network], ['Storage template', config?.image],
        ['Access model', 'Trusted local operator · loopback only'],
      ]} />
      {config?.regions.map(item => <Details key={item.id} rows={[[item.id, <code>{item.gateway}</code>], ['Configured coordinates', item.point?.join(', ')]]} />)}
      {!profiles && <Link className="button" to="/profiles">Connection Profiles</Link>}
    </div></Panel>
  </>;
}
