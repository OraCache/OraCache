import { useCallback, useEffect, useState } from 'react';

export interface RegionEndpoint {
  readonly id: string;
  readonly gateway: string;
  readonly grpcui?: boolean;
  readonly point?: readonly [number, number];
}
export interface Config {
  readonly benchmark_enabled?: boolean;
  readonly profile: string;
  readonly regions: readonly RegionEndpoint[];
  readonly grafana: string;
  readonly version: string;
  readonly write_enabled: boolean;
  readonly docker_writes: boolean;
  readonly image: string;
  readonly network: string;
}
export interface Region {
  readonly region_id: string;
  readonly role?: string;
  readonly gateway_endpoints?: readonly string[];
}
export interface Node {
  readonly node_id: string;
  readonly region: string;
  readonly address?: string;
  readonly state?: string;
  readonly zone?: string;
}
export interface Assignment {
  readonly partition_id?: number;
  readonly region: string;
  readonly group_id?: string;
  readonly leader_node_id?: string;
  readonly replica_node_ids?: readonly string[];
  readonly ready_replica_node_ids?: readonly string[];
  readonly readable?: boolean;
  readonly writable?: boolean;
  readonly observed_term?: string;
}
export interface Member {
  readonly peer_id: string;
  readonly node_id: string;
  readonly address: string;
  readonly raft_address: string;
  readonly voter?: boolean;
  readonly learner?: boolean;
  readonly outgoing_voter?: boolean;
}
export interface Membership {
  readonly region: string;
  readonly group_id: string;
  readonly partition_id?: number;
  readonly config_index?: string;
  readonly term?: string;
  readonly confirmed?: boolean;
  readonly joint?: boolean;
  readonly members?: readonly Member[];
  readonly removed_ids?: readonly string[];
}
export interface Topology {
  readonly revision?: string;
  readonly partition_count?: number;
  readonly regions?: readonly Region[];
  readonly nodes?: readonly Node[];
  readonly partitions?: readonly Assignment[];
  readonly memberships?: readonly Membership[];
}
export interface Container {
  readonly id: string;
  readonly name: string;
  readonly service: string;
  readonly node?: string;
  readonly image: string;
  readonly state: string;
  readonly status: string;
  readonly created: number;
  readonly networks: readonly string[] | null;
  readonly ports: readonly string[] | null;
  readonly managed: boolean;
}
export interface ObservedEvent {
  readonly at: string;
  readonly source: string;
  readonly title: string;
  readonly detail: string;
}
export interface Metric {
  readonly metric: Readonly<Record<string, string>>;
  readonly value: readonly [number, string];
}
interface Route {
  readonly NodeID: string;
  readonly Address: string;
  readonly Region: string;
}
export interface RouteView {
  readonly revision: number;
  readonly topology_revision?:number;
  readonly retired_count?:number;
  readonly local_region: string;
  readonly master_region: string;
  readonly partition_count: number;
  readonly read_routes: Readonly<Record<string, Route>>;
  readonly write_routes: Readonly<Record<string, Route>>;
}
export interface Snapshot {
  /** Browser-only marker when polling failed and a previously received snapshot remains visible. */
  readonly observation_stale?:boolean;
  readonly at: string;
  readonly topology_at: string;
  readonly control: string;
  readonly docker: string;
  readonly monitoring: string;
  readonly grafana: string;
  readonly config: Topology | null;
  readonly routes: Readonly<Record<string, RouteView>> | null;
  readonly metrics: readonly Metric[] | null;
  readonly containers: readonly Container[] | null;
  readonly events: readonly ObservedEvent[];
}
export interface OperationRequest {
  readonly operation: string;
  readonly action: 'add-learner' | 'promote' | 'remove' | 'replace';
  readonly group: string;
  readonly region: string;
  readonly partition: number;
  readonly node: string;
  readonly peer: string;
  readonly mode?: 'docker' | 'attach';
  readonly memory_mib?: number;
  readonly cpu_milli?: number;
  readonly remove?: string;
  readonly cleanup?: boolean;
}
export interface Operation {
  readonly request: OperationRequest;
  readonly state: string;
  readonly created: string;
  readonly updated: string;
  readonly index?: string;
  readonly error?: string;
  readonly steps: readonly { readonly at: string; readonly message: string }[] | null;
}

export class ApiError extends Error {
  constructor(message: string, readonly transport?: string, readonly duration?: number) {
    super(message);
  }
}

export async function api<T>(path: string, options: RequestInit = {}): Promise<T> {
  const result = await fetch('/api/v1' + path, {
    ...options,
    headers: { 'Content-Type': 'application/json', ...(options.headers ?? {}) },
  });
  if (!result.ok) {
    const error: { error?: string; transport?: string; duration_ms?: number } = await result.json().catch(() => ({}));
    throw new ApiError(error.error ?? `HTTP ${result.status}`, error.transport, error.duration_ms);
  }
  return result.json() as Promise<T>;
}
export function send<T>(path: string, body: unknown): Promise<T> {
  return api<T>(path, { method: 'POST', body: JSON.stringify(body) });
}
export function message(error: unknown): string {
  return error instanceof Error ? error.message : 'Request failed';
}

export function useQuery<T>(path: string | undefined, interval = 0): {
  readonly data: T | undefined;
  readonly error: string;
  readonly refresh: () => void;
} {
  const [record, setRecord] = useState<{ path: string; data?: T; error: string }>();
  const [version, setVersion] = useState(0);
  const refresh = useCallback(() => setVersion(value => value + 1), []);
  useEffect(() => {
    if (path === undefined) return;
    let disposed = false;
    let timer: ReturnType<typeof setTimeout>;
    const controller = new AbortController();
    const poll = async (): Promise<void> => {
      try {
        const data = await api<T>(path, { signal: controller.signal });
        if (!disposed) setRecord({ path, data, error: '' });
      } catch (error) {
        if (!disposed) {
          setRecord(prior => ({ path, data: prior?.path === path ? prior.data : undefined, error: message(error) }));
        }
      } finally {
        if (!disposed && interval > 0) timer = setTimeout(() => { void poll(); }, interval);
      }
    };
    void poll();
    return () => { disposed = true; controller.abort(); clearTimeout(timer); };
  }, [path, version, interval]);
  return { data: record?.path === path ? record?.data : undefined, error: record?.path === path ? record?.error ?? '' : '', refresh };
}

export function freshControl(snapshot:Snapshot|undefined):boolean {
  return snapshot?.control==='connected'&&!snapshot.observation_stale;
}
export function displayedControl(snapshot:Snapshot|undefined):string {
  return snapshot?.observation_stale?'Stale':snapshot?.control??'Connecting';
}

export function metric(snapshot: Snapshot | undefined, name: string, id?: string, region?: string,
  labels: Readonly<Record<string, string>> = {}): Metric | undefined {
  return snapshot?.metrics?.find(item => item.metric.console_metric === name &&
    (id === undefined || item.metric.node_id === id) && (region === undefined || item.metric.region === region) &&
    Object.entries(labels).every(([key, value]) => item.metric[key] === value));
}

/** A node may participate in more than one Raft group. Group-scoped metrics
 * must carry the actual partition label; never pick a different group's series. */
export function partitionMetric(snapshot:Snapshot|undefined,name:string,node:string|undefined,region:string|undefined,partition:number|undefined):Metric|undefined {
  if(node===undefined||region===undefined||partition===undefined)return undefined;
  const matches=(snapshot?.metrics??[]).filter(item=>item.metric.console_metric===name&&item.metric.node_id===node&&item.metric.region===region&&item.metric.partition===String(partition));
  const first=matches[0];
  return first&&matches.every(item=>item.value[0]===first.value[0]&&item.value[1]===first.value[1])?first:undefined;
}
