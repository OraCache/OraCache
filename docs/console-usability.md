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

All actions are local, maintain read-only capabilities of the demo, and use
only actual measured data. Browser screenshots/test logs are generated
locally, not committed as assets.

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
