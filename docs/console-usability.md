# Console usability work

## Sprint baseline

Audit of all 17 first-party console routes on the actual three-region profile demo:
desktop Russian/dark and English/light (1480px), mobile Russian/dark (390px),
51 captures. The design is a warm charcoal/ivory operations console, using
OraCache orange for actions and green for verified health, not a copied
Speedtest or a generic monitoring template.

Observed issues and decisions:

- Small screens wasted 58px on an icon-only menu. Provide one native
  keyboard-accessible drawer containing the same navigation and profile.
- Regional tables squeezed identifiers; preserve exact columns, provide a
  scrollable and keyboard-focusable region with an explicit scroll hint.
- The topology map only exposed one fully expanded region when there were
  three; the others were anonymous pins. Add labeled markers and a region
  picker. No unmeasured replication traffic or coordinates claimed as fact.
- On the lightweight benchmark profile, Docker and Prometheus are intentionally
  not configured. Do not present this as an operational outage. Explain
  missing sources; never synthesize metrics or enable Docker access simply for UI.
- In the overview, expose topology and readiness first, then operations,
  measurement tools and exact source-specific details. Keep gateway RPC and p95
  visible even if the monitoring integration is absent.
- All read/write partition health needs to be accounted for. A single writable
  partition is not sufficient. In the replication view, select the exact
  source leader, destination region and partition for outbox observations.
- A completed write/replication run must not appear under the read form.
  Deep-link either experiment and distinguish the draft for the next run
  from the observed result. The latest result is restored from the load
  service on reload; separate scenarios are retained during the page session.

## Research and rationale

- [Google SRE, Monitoring Distributed Systems](https://sre.google/sre-book/monitoring-distributed-systems/):
  operational monitoring prioritizes latency, traffic, errors and saturation;
  separate error latency from successful requests.
- [Grafana dashboard design](https://grafana.com/docs/grafana/latest/visualizations/dashboards/build-dashboards/best-practices/):
  start with decisions and drill-down, consistent metrics and units; use
  visualizations suited to a question rather than decoration.
- [WCAG reflow](https://www.w3.org/WAI/WCAG22/Understanding/reflow.html) and
  [use of color](https://www.w3.org/WAI/WCAG22/Understanding/use-of-color):
  keep actual navigation accessible at small widths; use language alongside
  colors and preserve two-dimensional data in appropriately scrolling sections.
- [k6 load models](https://grafana.com/docs/k6/latest/using-k6/scenarios/concepts/open-vs-closed/):
  bounded concurrent requests can reduce achieved dispatch rate when response
  time rises. Do not characterize a fixed dispatch cap as guaranteed open
  arrival throughput. Compare actual completed throughput, error counts
  and latency for the same workload.

All changes are local and keep the demo console's general cluster and Docker write capabilities disabled. The separate opt-in synthetic profile freshness and replication experiments explicitly perform bounded demo writes; the UI uses only actual observations. Browser screenshots/test logs are generated locally, not committed as assets.

## Interval instrumentation

Read comparisons retain all six phase aggregate metrics and the real gauge.
The load generator now additionally records completion times, then computes
bounded non-overlapping interval distributions outside the hot request loop.
An interval percentile comes from the actual successful responses in that
interval, never from averaging phase percentiles. The final phase is verified
against the direct baseline and PostgreSQL independently. See
[Prometheus percentile and aggregation guidance](https://prometheus.io/docs/practices/histograms/).
The step chart keeps missing latency as a gap. On replication, an ordinal
matrix displays each confirmation and each local slave verification without
exposing synthetic keys or payloads. Both traces are included in run JSON.
Native dialogs follow the W3C [HTML dialog accessibility technique](https://www.w3.org/WAI/WCAG22/Techniques/html/H102).

## Route atlas / membership navigation
The new atlas visualizes **observed** CP and Gateway route snapshots, not synthetic service health or an historical heatmap. A remote read route, missing write route, missing read route, intentionally unobserved Gateway and stale/revision-mismatched view have distinct textual/icon states. The original exact group/member/config-index and route data remains in the regional table, now with both observed read and write destination/addresses. Use the region header or any partition cell to filter the detail; the table and membership view have URL-backed region, partition, search and status filters. Keyboard users can move between cells with arrow keys within a region. A bounded list (10/20/50 per page) avoids rendering hundreds of membership forms/rows at once; no data is deleted or aggregated away. The actual serving Storage Node links in a recorded replication trace open the corresponding filtered group and node.

Research: [Carbon data table guidance](https://www.carbondesignsystem.com/building-blocks/core/components/data-table/guidelines) (search, filters, pagination), [WAI-ARIA keyboard interface practices](https://www.w3.org/WAI/ARIA/apg/practices/keyboard-interface/) (roving focus and meaningful keyboard behavior), [Grafana state visualization](https://grafana.com/docs/grafana/latest/visualizations/panels-visualizations/visualizations/status-history/) (state categories must not be presented as a time series without historical samples).

## Architecture explorer
The Services page separates the Control Plane from selectable conceptual paths for
GET, PUT/DELETE, asynchronous cross-region replication and configuration/heartbeats.
The paths explicitly distinguish synchronous local Raft commit, direct Sender to
Receiver delivery, the client's cache-aside database access, and CP out of the hot
path. No path is presented as an observed packet trace. Each flow step leads to
relevant live inspection; the separate regional footprint uses CP node/group
state and observed routing maps with revision, timestamp and stale/unobserved
indicators. Docker module inventory remains separate and keeps previously unknown
observed services visible, without requiring Docker access. This follows the
[C4 diagram notation guidance](https://c4model.com/diagrams/notation) on explicit
relationship meaning, direction and legend, and Grafana's overview-to-drilldown
approach above. No topology or data-plane contract changed.

## Replication monitoring and recorded probes
The Replication page separates instantaneous Prometheus outbox gauges from the
last terminal load-generator replication experiment. The latter shows actual
ACK successes and post-ACK local slave verification percentiles, explicitly
labels the configured WAN RTT separately, and deep-links to the exact archived
write trace. This is recorded evidence, not ongoing monitoring; the journal keeps
the last eight terminal runs (now persisted in the demo's dedicated local volume). A missing archived
run is not silently replaced by a different result.

For continuous monitoring, outbox observations are keyed by source region,
destination, shard and confirmed source leader. A duplicate conflicting sample,
missing leader or missing counter is not treated as zero. Occupancy uses only
complete same-evaluation-time gauges with a positive limit; raw queue/limit
values and their query timestamps remain visible for partial observations. The
structured table provides sorting, filtering, scoped links and pagination while
retaining every discovered direction. The display is supported by [Prometheus
instant-query semantics](https://prometheus.io/docs/prometheus/latest/querying/api/#instant-queries),
not a claim that query time equals the original scrape time.

## Profile inspection and local cache evidence
A successful cache-aside manual HTTP response carries its exact synthetic
`X-Profile-Cache-Key` (only the manual namespace, never timed run namespaces or
direct SQL responses). The console's profile inspector links that key into the
Data Explorer. The validated deep link prefills an existing synthetic key; it
never executes an automatic read or writes and does not place arbitrary cache
keys in URLs. The subsequent GET reads the actual cache and may return MISS if
the entry expired. The regional comparison separately reports confirmed local
GET responses, status, observed revision, exact SHA-256 and serving Storage Node.
Matching local observations are not an atomic global snapshot. Changing the key
clears old actionable results; the value viewer formats a bounded JSON display
without mutating the raw bytes, exact numeric lexemes or binary exports.

## Local defence-ready report
Completed, cancelled or errored measurements can be exported from the current
benchmark or the exact run journal as a self-contained, localized HTML document.
It contains the measured comparison charts, absolute metrics, frozen setup and
routing topology, request-sequence digest, actual post-ACK replication outcomes,
interval data, explicit validity warnings and the full exact run JSON. No
relative speedup is presented if a run is incomplete or counter-inconsistent;
a slower measured cache remains visible. The document has no scripts or external
assets, uses a restrictive CSP, and escapes all dynamic content. Printing uses
[print-specific CSS](https://developer.mozilla.org/en-US/docs/Web/CSS/Guides/Media_queries/Printing)
for a readable A4 summary; the full raw record and expandable detailed intervals
remain in the HTML. The browser creates a temporary Blob URL only when the
operator requests a download. This does not publish or upload the report.

## Replication measurement network and accessibility pass
The actual gRPC diagram explicitly separates two generator RPC paths (`Put/ACK`
through master Gateway and `LocalOnly GET` through slave Gateways) from the
asynchronous sender/receiver link between Storage Nodes. The shared clickable
OraCache topology block remains in the network visual, including real gateway,
shard and replica counts and editable per-target RTT. HTTP/SQL links are shown
as an inactive compact strip, not a faded or misleading measured path. Read and
replication RTT preset changes preserve the other scenario's HTTP draft; fixed
network values remain frozen during each measurement. Flow markers reflect
observed completed outcomes and are not packet traces.

An independent read-only audit at 320px found dim text and control-boundary
contrast issues and narrow trace index targets. Updated semantic text/control
colors (normal text at least 4.5:1 on the relevant surface, field borders at
least 3:1), removed blanket opacity from inactive readable elements, expanded
trace controls to 24px minimum, and added Home/End navigation. Both themes and
reflow are covered by browser checks following WCAG [contrast minimum](https://www.w3.org/WAI/WCAG22/Understanding/contrast-minimum), [non-text contrast](https://www.w3.org/WAI/WCAG22/Understanding/non-text-contrast) and [target size](https://www.w3.org/WAI/WCAG22/Understanding/target-size-minimum).

## Observation scopes and stale-data handling

The overview labels CP readiness separately from the observed Gateway map. Map
counts are entries / catalog partitions, not successful RPCs or verified
bucket-ownership coverage (prepared/retired groups can affect the denominator).
Catalog revision mismatches, disagreements with reported leader IDs or readiness,
and missing maps remain distinct. A browser polling error explicitly retains and
labels the last received snapshot; it does not convert an old CP observation
into a new one. Membership actions require current confirmed CP data in addition
to the server's own checks. The index from GroupMembership is its configuration
index, not a Raft applied index.

Node inspection is scoped to observed region/partition/group membership or
assignment. Registered-only nodes do not inherit partition 0 or a foreign Raft
term. Nodes in multiple groups can select the exact group. Storage and Raft
metric lookups require the real node/region/partition labels, so a series from
another group cannot accidentally become the selected group's value. Grafana
health probes and grpcui capability are described independently of configured
addresses; missing integrations have links to existing working console views.


## Final acceptance on the local demo

On 2026-12-24 the existing isolated Colima stacks were verified with actual
Control Plane and Gateway state, not mocked topology:

| Stack | Live topology | Containers | Console routes / browser views |
| --- | --- | ---: | ---: |
| Local profile demo (:4088) | 1 region, 1 shard, RF3, 1 Gateway | 10 | 17 / 51 |
| Regional profile demo (:4089) | 3 regions, 2 shards each, RF1, 2 Gateways per region | 22 | 18 / 54 |

Both themes and languages were exercised at 1480, 390 and 320 px. The 105
real route/scenario views included 2400 checks of accessible control names,
with no unnamed controls, unexpected horizontal page overflow or JavaScript
page errors. This is a targeted browser check, not a formal WCAG conformance
claim. Separate tests exercised live rate modes, cancellation and stale run
IDs, WAN cleanup, matched experiments, actual regional delivery, exact exports,
network/membership drill-down and recorded evidence after restart. The 73
frontend unit tests, production build and ESLint passed. `make test` passed
793 main-module, 1 protobuf-module and 26 CLI race tests; `make vet` passed.

Each load generator was subsequently restarted on its existing named volume
without restarting PostgreSQL, CP, Gateways or Storage Nodes. All eight saved
records per stand were byte-for-byte identical through their archive API,
including exact numeric evidence. The UI restored the latest archived results
per scenario and the Overview continued to link their exact IDs. Both generators
were idle, all configured proxy toxics cleared, both topologies ready, and
synthetic profile #1 returned its original city. Only the console loopback
ports were published; no privileged containers, host network or Docker socket
were added to either demo. The cold-start configuration generator also passed
36 supported / 12 rejected bounded shape combinations (render-only matrix,
not 36 actual clusters). No claim of production load or fault coverage follows
from these tests; see [defence guide](console/demo-defense.md) and
[benchmark methodology](profile-benchmark.md).


The final read-only archive completeness check then opened **every one of the
16 retained records** through the actual browser and verified both independent
downloads: 16 exact JSON files and 16 offline HTML reports containing the exact
JSON text, including the cancelled experiment. At 390 px every report reflowed,
there were no external requests or scripts, and Escape returned focus to the
journal trigger. On both real stands, invalid loopback Host/Origin, absent
mutation Origin, non-JSON, malformed JSON, out-of-bounds requests and an
out-of-scope synthetic profile ID returned their expected 403/415/400 statuses.
Current experiment and history bytes were unchanged. The additional four
Chrome tests in `benchmark-archive-completeness.spec.ts` passed without starting
any new run. These are bounded tests of the existing local HTTP controls,
not a penetration test or a claim that the console is safe to expose publicly.
The lightweight browser resource smoke also confirmed the benchmark JS/CSS
chunk is not loaded on Overview, and reduced-motion mode ran zero animations.
