import { memo, useEffect, useMemo, useState } from 'react';
import { BatchChart, MetricChart, type ChartRun, type Metric } from './Charts';
import { CommunicationGraph, kindColor } from './CommunicationGraph';
import { EVENT_LIMIT, type Store } from './store';
import { refreshLabel, refreshOptions, sections, type RefreshSettings, type Section } from './refresh';
import { useSlice, type FrameKind, type TelemetryStore } from './telemetryStore';
import type { HistoryResponse, RoutingObservation, RunRecord } from './types';

export const fmt = (value: number | null | undefined, digits = 1) => value == null ? '—' : value.toLocaleString(undefined, { maximumFractionDigits: digits });
export const date = (ms: number) => new Date(ms).toLocaleString();
const milliseconds = (us: number | null) => us == null ? null : us / 1000;
export interface EventFilter { stage: string; kind: string; moduleId: string; search: string }
interface SectionProps { store: TelemetryStore; refreshMs: number; frozen: boolean }
export function matchesFilter(e: RoutingObservation, f: EventFilter, withSearch = true) {
  return (f.stage === 'all' || e.stage === f.stage) && (f.kind === 'all' || e.kind === f.kind) &&
    (f.moduleId === 'all' || e.from === f.moduleId || e.to === f.moduleId) &&
    (!withSearch || `${e.message_id} ${e.from} ${e.to} ${e.error || ''}`.toLowerCase().includes(f.search.toLowerCase()));
}
const RefreshBadge = ({ ms, frozen }: { ms: number; frozen: boolean }) =>
  <span className="badge refresh-badge" title="Section refresh rate">{frozen || ms <= 0 ? '❚❚ held' : `⟳ ${refreshLabel(ms)}`}</span>;

const selectPulse = (s: Store) => ({ run: s.current_run, latest: s.samples.at(-1), previous: s.samples.at(-2) });
export const PulseSection = memo(function PulseSection({ store, refreshMs, frozen }: SectionProps) {
  const { run, latest, previous } = useSlice(store, selectPulse, refreshMs, frozen);
  const lastInterval = latest && previous ? latest.timestamp_ms - previous.timestamp_ms : null;
  return <section className="panel overview"><div className="section-head"><div><span className="eyebrow">02 / Observe</span><h2>Live pulse</h2></div><div className="badges"><RefreshBadge ms={refreshMs} frozen={frozen} /><span className="badge">{run?.id || 'Awaiting run'}</span></div></div>
    <div className="cards">
      {([['Latest batch', latest?.latest_latency_us == null ? null : latest.latest_latency_us / 1000, 'ms'], ['Batch rate', latest?.exchanges_per_second, '/s'], ['Host RSS', latest ? latest.rss_kb / 1024 : null, 'MiB'], ['Completed trips', latest?.trips_total, 'trips']] as const).map(([label, number, unit]) =>
        <div className="metric-card" key={label}><span>{label}</span><strong>{fmt(number)}<small>{unit}</small></strong></div>)}
    </div>
    <div className="pulse-details"><span>CPU {fmt(latest?.cpu_percent)}%</span><span>Threads {fmt(latest?.threads, 0)}</span><span>Exchanges {fmt(latest?.exchanges_total, 0)}</span><span>Observed interval {fmt(lastInterval, 0)} ms</span><span>Last sample {latest ? date(latest.timestamp_ms) : '—'}</span></div>
    {latest?.latency_window && <p className="hint">Server completed-batch window · n={latest.latency_window.count} · p50 {fmt(milliseconds(latest.latency_window.p50_us))} / p95 {fmt(milliseconds(latest.latency_window.p95_us))} / p99 {fmt(milliseconds(latest.latency_window.p99_us))} ms. Bounded measurements, not sample copies.</p>}
    {latest?.routing && <p className="hint">Routing totals · accepted {latest.routing.accepted} · enqueued {latest.routing.delivered} · failed {latest.routing.failed} · observer dropped {latest.routing.dropped}</p>}
    {latest && latest.routing == null && <p className="hint">Routing totals unavailable for this sample. Older retained files may not include routing instrumentation.</p>}
  </section>;
});

const selectGraph = (s: Store) => ({ events: s.events, modules: s.samples.at(-1)?.modules, run: s.current_run });
export const GraphSection = memo(function GraphSection({ store, refreshMs, frozen, filter, reduced, connected, fallbackCount }: SectionProps & {
  filter: EventFilter; reduced: boolean; connected: boolean; fallbackCount: number;
}) {
  const { events, modules, run } = useSlice(store, selectGraph, refreshMs, frozen);
  const filtered = useMemo(() => events.filter(e => matchesFilter(e, filter, false)), [events, filter]);
  return <CommunicationGraph modules={modules ?? []} count={run?.config.module_count ?? fallbackCount} events={filtered}
    reduced={reduced} refreshMs={frozen ? 0 : refreshMs} live={connected && !frozen && refreshMs > 0 && run?.status === 'running'} />;
});

const selectCharts = (s: Store) => ({ samples: s.samples, run: s.current_run, recent: s.recent_runs[0] });
export const ChartsSection = memo(function ChartsSection({ store, refreshMs, frozen, visible, windowMs, moduleId, reduced, selectedRuns, history }: SectionProps & {
  visible: Metric[]; windowMs: number; moduleId: string; reduced: boolean; selectedRuns: string[]; history: Record<string, HistoryResponse>;
}) {
  // Historical comparisons are static, so stop pulling live samples while they are shown.
  const live = useSlice(store, selectCharts, refreshMs, frozen || selectedRuns.length > 0);
  const chartRuns = useMemo((): ChartRun[] => {
    if (selectedRuns.length) return selectedRuns.flatMap(id => history[id] ? [{ run: history[id].run, samples: history[id].samples }] : []);
    const run = live.run ?? live.recent;
    return run ? [{ run, samples: live.samples.filter(s => s.run_id === run.id) }] : [];
  }, [selectedRuns, history, live]);
  return <>{visible.map(metric => <MetricChart key={metric} metric={metric} runs={chartRuns} windowMs={windowMs} moduleId={moduleId} reduced={reduced} refreshMs={refreshMs} />)}</>;
});

const selectBatches = (s: Store) => s.batches;
export const HistogramSection = memo(function HistogramSection({ store, refreshMs, frozen, windowMs, reduced }: SectionProps & { windowMs: number; reduced: boolean }) {
  const batches = useSlice(store, selectBatches, refreshMs, frozen);
  return <BatchChart batches={batches} windowMs={windowMs} reduced={reduced} refreshMs={refreshMs} />;
});

const selectGuests = (s: Store) => ({ modules: s.samples.at(-1)?.modules, runId: s.current_run?.id });
export const GuestSection = memo(function GuestSection({ store, refreshMs, frozen, moduleId, canKill, onKill }: SectionProps & {
  moduleId: string; canKill: (runId: string | undefined) => boolean; onKill: (id: string) => void;
}) {
  const { modules = [], runId } = useSlice(store, selectGuests, refreshMs, frozen);
  return <section className="panel"><div className="section-head"><div><span className="eyebrow">Guest stores</span><h2>Health & resource ledger</h2></div><div className="badges"><RefreshBadge ms={refreshMs} frozen={frozen} /><span className="hint">Kill controls target the active run</span></div></div>
    <div className="table-wrap"><table><thead><tr>{['Module', 'State / health', 'Restarts', 'Received', 'Sent', 'Busy wall ms', 'Memory MiB', 'Peak MiB', 'Action'].map(h => <th key={h}>{h}</th>)}</tr></thead><tbody>
      {modules.filter(m => moduleId === 'all' || m.id === moduleId).map(m => <tr key={m.id}><td><strong>{m.id}</strong></td><td>{m.state} / {m.health || 'unknown'}</td><td>{m.restart_count ?? 0}</td><td>{fmt(m.messages_received, 0)}</td><td>{fmt(m.messages_sent, 0)}</td><td>{fmt(m.busy_micros / 1000)}</td><td>{fmt(m.memory_bytes / 1048576)}</td><td>{fmt(m.peak_memory_bytes / 1048576)}</td><td><button className="danger small" disabled={!canKill(runId)} onClick={() => onKill(m.id)}>Kill {m.id}</button></td></tr>)}
    </tbody></table></div>{!modules.length && <p className="empty">Guest metrics appear when a run starts.</p>}
  </section>;
});

const selectEvents = (s: Store) => ({ events: s.events, observerDropped: s.observerDropped, browserDropped: s.browserDropped, gapDropped: s.gapDropped, animationSuppressed: s.animationSuppressed });
export const EventsSection = memo(function EventsSection({ store, refreshMs, frozen, filter, setFilter }: SectionProps & {
  filter: EventFilter; setFilter: (patch: Partial<EventFilter>) => void;
}) {
  const view = useSlice(store, selectEvents, refreshMs, frozen);
  const [inspected, setInspected] = useState<RoutingObservation | null>(null);
  const filtered = useMemo(() => view.events.filter(e => matchesFilter(e, filter)), [view.events, filter]);
  const kinds = useMemo(() => [...new Set(view.events.map(e => e.kind))].sort(), [view.events]);
  const displayEvents = filtered.slice(-100).reverse();
  return <section className="panel events"><div className="section-head"><div><span className="eyebrow">04 / Inspect</span><h2>Observed routing events</h2></div><div className="badges"><RefreshBadge ms={refreshMs} frozen={frozen} /><span className="badge">LIVE ONLY · {view.events.length}/{EVENT_LIMIT}</span></div></div>
    <div className="toolbar"><label>Stage<select value={filter.stage} onChange={e => setFilter({ stage: e.target.value })}><option value="all">All stages</option><option>accepted</option><option>delivered</option><option>failed</option></select></label>
      <label>Message kind<select value={filter.kind} onChange={e => setFilter({ kind: e.target.value })}><option value="all">All kinds</option>{kinds.map(k => <option key={k}>{k}</option>)}</select></label>
      <label className="search">Find envelope / endpoint<input type="search" value={filter.search} onChange={e => setFilter({ search: e.target.value })} placeholder="Message ID, guest or failure…" /></label></div>
    <div className="loss-counters"><span>Observer dropped <b>{view.observerDropped}</b></span><span>Browser evicted <b>{view.browserDropped}</b></span><span>Stream gap lost <b>{view.gapDropped}</b></span><span>Animation cap suppressed <b>{view.animationSuppressed}</b></span></div>
    <p className="hint">Showing latest 100 of {filtered.length} filtered retained observations. Metadata only; message IDs identify envelopes, not complete trips. Resync replaces buffers and buffer-specific counters; stream-gap loss remains session-cumulative.</p>
    <div className="table-wrap event-scroll"><table><thead><tr>{['Time', 'Envelope', 'Path (via host)', 'Kind', 'Bytes', 'Stage'].map(h => <th key={h}>{h}</th>)}</tr></thead><tbody>
      {displayEvents.map((event, i) => <tr key={`${event.message_id}:${event.stage}:${event.timestamp_ms}:${i}`}><td>{new Date(event.timestamp_ms).toLocaleTimeString()}</td><td><button className="text-button" onClick={() => setInspected(event)}>{event.message_id}</button></td><td>{event.from} → host → {event.to}</td><td style={{ color: kindColor(event.kind) }}>{event.kind}</td><td>{event.payload_bytes}</td><td><span className={`stage ${event.stage}`}>{event.stage}</span></td></tr>)}
    </tbody></table></div>
    {!displayEvents.length && <p className="empty">No matching live observations. Historical files do not contain traffic replay.</p>}
    {inspected && <div className="inspection"><div className="section-head"><strong>Envelope {inspected.message_id}</strong><button onClick={() => setInspected(null)}>Close inspection</button></div><p>{date(inspected.timestamp_ms)} · {inspected.from} → host → {inspected.to} · {inspected.kind} · {inspected.payload_bytes} bytes · {inspected.stage}</p><p>{inspected.error || (inspected.stage === 'accepted' ? 'Accepted by the host bus; destination delivery has not been proven by this observation.' : 'Enqueued at the destination; guest processing has not been proven by this observation.')}</p></div>}
  </section>;
});

const streamKinds: FrameKind[] = ['sample', 'traffic', 'batch', 'run'];
function useStreamRates(store: TelemetryStore) {
  const [rates, setRates] = useState<Record<string, number>>({});
  useEffect(() => {
    let previous = { ...store.frames, events: store.trafficEvents }, at = performance.now();
    const timer = setInterval(() => {
      const now = performance.now(), seconds = (now - at) / 1000;
      const current = { ...store.frames, events: store.trafficEvents };
      setRates(Object.fromEntries(Object.entries(current).map(([k, v]) => [k, (v - previous[k as keyof typeof previous]) / seconds])));
      previous = current; at = now;
    }, 1000);
    return () => clearInterval(timer);
  }, [store]);
  return rates;
}
export function RefreshPanel({ store, settings, setSection, applyAll, reset, run, connected, pending, applySampling }: {
  store: TelemetryStore; settings: RefreshSettings; setSection: (s: Section, ms: number) => void; applyAll: (ms: number) => void; reset: () => void;
  run: RunRecord | null; connected: boolean; pending: string; applySampling: (sample_interval_ms: number, traffic_batch_ms: number) => void;
}) {
  const rates = useStreamRates(store);
  const [sampleMs, setSampleMs] = useState(1000);
  const [trafficMs, setTrafficMs] = useState(50);
  useEffect(() => {
    if (run) { setSampleMs(run.config.sample_interval_ms); setTrafficMs(run.config.traffic_batch_ms ?? 50); }
  }, [run?.id, run?.config.sample_interval_ms, run?.config.traffic_batch_ms]);
  const running = run?.status === 'running';
  const valid = sampleMs >= 50 && sampleMs <= 10000 && trafficMs >= 50 && trafficMs <= 1000;
  return <section className="panel refresh-panel"><div className="section-head"><div><span className="eyebrow">Tune</span><h2>Refresh & sampling</h2></div>
    <div className="toolbar"><label>Apply to all sections<select value="" onChange={e => e.target.value !== '' && applyAll(Number(e.target.value))}><option value="">Choose…</option>{refreshOptions.map(ms => <option key={ms} value={ms}>{refreshLabel(ms)}</option>)}</select></label><button type="button" onClick={reset}>Reset defaults</button></div></div>
    <div className="refresh-grid">
      <fieldset><legend>Browser redraw · per section</legend>
        <div className="fields">{(Object.keys(sections) as Section[]).map(section => <label key={section}>{sections[section].label}
          <select value={settings[section]} onChange={e => setSection(section, Number(e.target.value))}>{refreshOptions.map(ms => <option key={ms} value={ms}>{refreshLabel(ms)}</option>)}</select></label>)}</div>
        <p className="hint">Each section pulls from the WebSocket buffer on its own timer and repaints only when its own data changed. Saved in this browser. Data keeps arriving while a section is held.</p>
      </fieldset>
      <fieldset disabled={!running || !connected || Boolean(pending)}><legend>Server sampling · active run</legend>
        <form className="fields" onSubmit={e => { e.preventDefault(); if (valid) applySampling(sampleMs, trafficMs); }}>
          <label>Metric sample interval · ms<input type="number" min={50} max={10000} step={1} required value={sampleMs} onChange={e => setSampleMs(e.target.valueAsNumber)} /></label>
          <label>Traffic batch interval · ms<input type="number" min={50} max={1000} step={1} required value={trafficMs} onChange={e => setTrafficMs(e.target.valueAsNumber)} /></label>
          <button className="primary" disabled={!valid}>{pending === 'Sampling' ? 'Applying…' : 'Apply without restart'}</button>
        </form>
        <p className="hint">{running ? `Active run ${run!.id} samples every ${run!.config.sample_interval_ms} ms and batches routing traffic every ${run!.config.traffic_batch_ms ?? 50} ms.` : 'Start a run to retune its sampling live. Start-time values come from the run configuration.'} Sampling controls how much data is produced and retained; redraw rates only control painting.</p>
      </fieldset>
    </div>
    <div className="loss-counters stream-rates" role="status">{streamKinds.map(kind => <span key={kind}>{kind} frames <b>{fmt(rates[kind] ?? 0)}/s</b></span>)}<span>routing events <b>{fmt(rates.events ?? 0, 0)}/s</b></span></div>
  </section>;
}
