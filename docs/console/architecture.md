# OraCache Console

The implementation starts at `392323026efd5660d298e42721774e2d3810bbd2` (the existing checkout). The remote main reviewed for comparison is `b7cfbcdb16cdf35131b125dfee405ac562fc17d9`. The checkout already contains CP discovery resilience work.

```mermaid
flowchart LR
  Browser --> Console["React UI · Go Console"]
  Console --> CP["CP API / Gateway live-view"]
  Console --> A["Regional Gateways / CacheGateway + MembershipAdmin"]
  Console --> P["Restricted Docker Provisioner"]
  P --> Engine["Docker Engine · Unix socket"]
  Console --> Metrics["Prometheus HTTP API"]
  Browser --> Grafana
  Browser --> RPC["grpcui / fixed regional Gateway"]
  RPC --> A
  A --> Raft["Regional Storage Node Raft groups"]
  CP --> Metrics
```

The Console is an observer and an administrator client. Gateway and Raft retain routing, write consistency, peer identity history and promotion checks. The demo has one logical partition with two regional Raft groups. The Console shows the live partition count.

The versioned HTTP API exposes provider status and topology, an allowlisted set of monitoring queries, data operations on a fixed Gateway, scoped Docker inventory, and a durable journal of administrative operations. ProtoJSON preserves byte strings and 64-bit integers. One additive Gateway read option returns the retained revisions for a known key. A global ScanKeys operation needs a bounded ordered index that the Store currently does not maintain.

Only the provisioner can reach the Docker socket. Its API accepts a node identity and a bounded resource budget. The configured project, image, network, CP endpoint and replication wiring determine the container configuration. Joint or uncertain membership blocks deletion. The Console cannot safely restart an in-memory Raft member under an existing identity.

Verification covers exact revision handling and region isolation, project-scoped Docker access and safe cleanup, and browser flows against an isolated Compose project.

## HTTP API

Console API paths in the table are relative to `/api/v1`. The process readiness
endpoint is served at `/healthz` on the root. Assets and the SPA are served by
the Go process. Each regional grpcui is proxied under `/grpcui/{region}/`.

| Method | Path | Data source |
|---|---|---|
| GET | `/config` | Configured endpoints, profile and capabilities |
| GET | `/snapshot` | CP live-view, Gateway route diagnostics, Prometheus instant vector, Docker inventory and events |
| POST | `/data/{get,put,delete,batch-get,batch-put}?region=…` | Fixed CacheGateway |
| POST | `/compare` | Independent local-only regional GET and SHA-256 |
| POST | `/profile/{encode,decode}` | Existing protobuf Profile descriptor |
| GET | `/infrastructure/{containers,networks,volumes}` | Scoped Docker Provider |
| GET | `/infrastructure/containers/{id}/{inspect,stats,logs}` | Scoped Docker Provider |
| GET, POST | `/operations` | Local journal and regional MembershipAdmin |
| GET | `/healthz` | Console HTTP process readiness |

Domain statuses remain in the protobuf result. HTTP transport failures have
a JSON error, gRPC code and elapsed time when available. ProtoJSON bytes are
Base64 and all protobuf revisions are decimal strings. The optional
`GetRequest.include_retained_revs` and `GetResponse.retained_revs` fields
extend the existing Gateway contract compatibly. The regional ReadIndex path
reads the value and revision list atomically under the Store lock. The new
read work is limited to one key and 100 numbers. The ordinary Get path keeps
its existing eviction and TTL behavior.

## Lifecycle and Docker boundary

One background worker serializes operations. The same ID binds to exactly one
request. The local file is written to a temporary file, synced, renamed and
the parent directory synced. At most 160 operations and 32 steps per operation
are retained. In-progress entries become reconcilable after restart. Unknown
results require retry with the original ID. Bounded recent events identify
their source as Docker Engine, observed CP/Docker changes or the journal.

The Provisioner listens on the Compose network, accepts a private bearer
secret and owns the Docker Unix socket. Docker resources are restricted to a
Compose project. The daemon call paths are fixed and use the official Engine
HTTP API. Node creation uses a locally available image ID, a fixed entrypoint,
validated peer aliases, the project's default network, resource caps,
restricted capabilities and no published ports. It uses the current Raft
membership for the seed list and checks the leader's Store and replication
configuration before adding a joiner. The Engine readiness check includes
matching runtime node, group, region and peer identity.

A retirement requires stable membership, a tombstone, a fresh CP
confirmation and absence from Gateway leader routes. The Provisioner
independently matches project, managed label, node ID, Peer ID and group
before cleaning up the exact container. This avoids cleanup after an
ambiguous commit or under a recycled identity. Prometheus continues to
discover scrape targets via the CP service discovery API.

The browser uses React, TypeScript, Vite and an SVG map with local geography.
Production assets and API share one origin. The backend stays on the Go
standard HTTP stack and generated gRPC clients. Grafana has a separate
Raft Inspector dashboard with region, partition and node filters. Upstream
grpcui displays the actual CacheGateway descriptors and GetMembership.
Cache writes use the same opt-in as the Console. Membership mutations go
through the Lifecycle Controller so arbitrary addresses cannot enter the
Docker admission workflow.
