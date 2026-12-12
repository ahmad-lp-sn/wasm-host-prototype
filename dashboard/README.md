# Experiment control room

```sh
cd dashboard
npm install
npm run typecheck
npm test
npm run build
```

Serve `dist` with the Rust dashboard. For development, `npm run dev` proxies `/api`
(including WebSocket upgrades) to `127.0.0.1:8080`. The proxy explicitly preserves
the browser's Host (`changeOrigin: false`), so backend Origin/Host validation
continues to apply without a bypass. All chart/graph dependencies are
bundled locally; no CDN, external fonts, or remote scripts are required.

The live stream bootstraps and reconnects with authoritative snapshots. A telemetry
gap requests `resync` even when its sequence is at or below the current watermark;
loss counts are recorded before normal frame deduplication. Stale views remain visible and commands are disabled until
the stream is live. `/api/state` is a one-time initial-connection fallback, not a
polling loop. Pausing the view never pauses a run or stops telemetry collection.

Frames land in `TelemetryStore` (outside React). Each section uses `useSlice` with
its own refresh interval from the *Refresh & sampling* panel (persisted in
`localStorage`) and re-renders only when its selected slice changed. Charts merge
data-only updates and downsample with min/max buckets (`downsample.ts`).

Charts support metric/guest filters, bounded time windows, zoom, and up to three
elapsed-time-aligned retained runs. Historical queries are explicit and capped at
10,000 samples. JSON/CSV links export retained data, not browser traffic buffers.
Refresh the selected range to update an active run's historical query.

Observed routing travels through the host. Acceptance is not delivery; enqueue is
not proof of guest processing. Dashed ring edges describe logical topology only.
Envelope IDs do not identify end-to-end trips. The separate illustrative demo
works offline, and its play/step/speed controls do not issue workload commands.
Node positions and focus survive ordinary telemetry updates; graph controls
provide pan, zoom, and fit. Reduced-motion preferences disable animation.

Browser retention: latest 2,000 live samples (10,000 per historical query),
2,000 event observations, 2,000 completed
batch measurements; animation is capped at 32 observations per frame. The event
table shows the latest 100 filtered observations. Observer drops, browser
evictions, stream gaps, and animation suppression are separately visible.
Resynchronization replaces these session buffers and buffer-specific loss counters;
the stream-gap loss counter persists for the browser session. Historical
files cannot reconstruct traffic or individual-batch distributions; optional
saved batch-window summaries remain distinguishable from live measurements.
Missing or null historical routing totals are unavailable, never zero observations;
the routing chart leaves gaps for samples without saved instrumentation.
