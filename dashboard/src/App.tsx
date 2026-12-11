import { useEffect, useMemo, useState, type FormEvent } from 'react';
import { BatchChart, MetricChart, metrics, type Metric, type ChartRun } from './Charts';
import { CommunicationGraph, kindColor } from './CommunicationGraph';
import { useTelemetry, readJson } from './useTelemetry';
import { boundedSamples, EVENT_LIMIT, HISTORY_SAMPLE_LIMIT } from './store';
import { defaultConfig, type RunConfig, type HistoryResponse, type RoutingObservation } from './types';

const fields: { key: keyof RunConfig; label: string; min: number; max: number }[] = [
  { key: 'module_count', label: 'Signal modules', min: 2, max: 16 },
  { key: 'payload_bytes', label: 'Payload · bytes', min: 12, max: 1024 },
  { key: 'round_trips', label: 'Trips / module / batch', min: 1, max: 1000 },
  { key: 'exchange_interval_ms', label: 'Exchange interval · ms', min: 10, max: 5000 },
  { key: 'sample_interval_ms', label: 'Sample interval · ms', min: 50, max: 10000 },
  { key: 'auto_stop_minutes', label: 'Auto-stop · minutes (0 = off)', min: 0, max: 1440 },
  { key: 'memory_mib', label: 'Guest memory cap · MiB', min: 1, max: 1024 },
  { key: 'max_table_elements', label: 'Table element cap', min: 1, max: 100000 },
  { key: 'health_check_interval_secs', label: 'Health interval · seconds', min: 1, max: 60 },
  { key: 'max_restarts_per_guest', label: 'Restart attempts / guest', min: 0, max: 100 },
  { key: 'epoch_interval_ms', label: 'Epoch interval · ms', min: 1, max: 1000 },
  { key: 'call_timeout_ms', label: 'Guest call timeout · ms', min: 10, max: 60000 },
];
const fmt = (value: number | null | undefined, digits = 1) => value == null ? '—' : value.toLocaleString(undefined, { maximumFractionDigits: digits });
const date = (ms: number) => new Date(ms).toLocaleString();
const milliseconds = (us: number | null) => us == null ? null : us / 1000;
function useReducedMotion() {
  const [reduced, setReduced] = useState(() => matchMedia('(prefers-reduced-motion: reduce)').matches);
  useEffect(() => {
    const media = matchMedia('(prefers-reduced-motion: reduce)');
    const listener = () => setReduced(media.matches);
    media.addEventListener('change', listener);
    return () => media.removeEventListener('change', listener);
  }, []);
  return reduced;
}
export default function App() {
  const { state, connection, error } = useTelemetry();
  const systemReduced = useReducedMotion();
  const [motionOff, setMotionOff] = useState(false);
  const reduced = motionOff || systemReduced;
  const [config, setConfig] = useState(defaultConfig);
  const [pending, setPending] = useState('');
  const [commandError, setCommandError] = useState('');
  const [notice, setNotice] = useState('');
  const [visible, setVisible] = useState<Metric[]>(['latency', 'rate', 'rss', 'guest', 'cpu', 'sent']);
  const [windowMs, setWindowMs] = useState(60000);
  const [moduleId, setModuleId] = useState('all');
  const [paused, setPaused] = useState(false);
  const [frozen, setFrozen] = useState(state);
  const [selectedRuns, setSelectedRuns] = useState<string[]>([]);
  const [history, setHistory] = useState<Record<string, HistoryResponse>>({});
  const [historyError, setHistoryError] = useState('');
  const [loadingHistory, setLoadingHistory] = useState(false);
  const [fromSeconds, setFromSeconds] = useState('');
  const [toSeconds, setToSeconds] = useState('');
  const [queryRevision, setQueryRevision] = useState(0);
  const [stage, setStage] = useState('all');
  const [kind, setKind] = useState('all');
  const [search, setSearch] = useState('');
  const [inspected, setInspected] = useState<RoutingObservation | null>(null);
  const view = paused ? frozen : state;
  const latest = view.samples.at(-1);
  const current = state.current_run;
  const active = current?.status === 'running' || current?.status === 'stopping';
  const connected = connection === 'Live' && state.ready && !state.resync;
  const modules = latest?.modules ?? [];
  const runs = useMemo(() => {
    const entries = [state.current_run, ...state.recent_runs].filter(r => r != null);
    return [...new Map(entries.map(r => [r.id, r])).values()];
  }, [state.current_run, state.recent_runs]);
  useEffect(() => {
    if (!selectedRuns.length) { setLoadingHistory(false); return; }
    const abort = new AbortController();
    let cancelled = false;
    setLoadingHistory(true); setHistoryError('');
    void Promise.all(selectedRuns.map(async id => {
      const run = runs.find(r => r.id === id);
      const query = new URLSearchParams({ limit: '10000' });
      if (run && fromSeconds !== '') query.set('from_ms', String(run.started_at_ms + Number(fromSeconds) * 1000));
      if (run && toSeconds !== '') query.set('to_ms', String(run.started_at_ms + Number(toSeconds) * 1000));
      const response = await readJson<HistoryResponse>(await fetch(`/api/runs/${encodeURIComponent(id)}/samples?${query}`, { signal: abort.signal }));
      return [id, { ...response, samples: boundedSamples(response.samples, id, HISTORY_SAMPLE_LIMIT) }] as const;
    })).then(results => {
      if (!cancelled) setHistory(Object.fromEntries(results));
    }).catch(e => { if (!cancelled) setHistoryError(`History query failed: ${(e as Error).message}`); })
      .finally(() => { if (!cancelled) setLoadingHistory(false); });
    return () => { cancelled = true; abort.abort(); };
  }, [selectedRuns.join('|'), queryRevision]);
  const chartRuns: ChartRun[] = selectedRuns.length
    ? selectedRuns.flatMap(id => history[id] ? [{ run: history[id].run, samples: history[id].samples }] : [])
    : view.current_run ? [{ run: view.current_run, samples: view.samples.filter(s => s.run_id === view.current_run!.id) }]
      : view.recent_runs[0] ? [{ run: view.recent_runs[0], samples: view.samples.filter(s => s.run_id === view.recent_runs[0].id) }] : [];
  const filteredEvents = view.events.filter(e => (stage === 'all' || e.stage === stage) &&
    (kind === 'all' || e.kind === kind) && (moduleId === 'all' || e.from === moduleId || e.to === moduleId) &&
    `${e.message_id} ${e.from} ${e.to} ${e.error || ''}`.toLowerCase().includes(search.toLowerCase()));
  const kinds = [...new Set(view.events.map(e => e.kind))].sort();
  const displayEvents = filteredEvents.slice(-100).reverse();
  async function command(path: string, name: string, body?: RunConfig) {
    setPending(name); setCommandError(''); setNotice('');
    try {
      const response = await fetch(path, {
        method: 'POST', headers: body ? { 'Content-Type': 'application/json' } : undefined,
        body: body ? JSON.stringify(body) : undefined,
      });
      await readJson(response);
      setNotice(`${name} accepted. Awaiting authoritative stream update.`);
    } catch (e) { setCommandError((e as Error).message); }
    finally { setPending(''); }
  }
  function start(event: FormEvent) { event.preventDefault(); void command('/api/start', 'Start', config); }
  function togglePause() {
    if (!paused) setFrozen(state);
    setPaused(!paused);
  }
  const lastInterval = view.samples.length >= 2 ? latest!.timestamp_ms - view.samples.at(-2)!.timestamp_ms : null;
  const observedRun = chartRuns[0]?.run;
  return <main>
    <header className="topbar">
      <div className="brand"><span className="brand-mark">W</span><div><strong>WASM / LAB</strong><small>Host-mediated experiment observatory</small></div></div>
      <div className={`connection ${connected ? 'online' : ''}`} role="status"><span className="dot" />{connection}</div>
    </header>
    <div className="title-row"><div><span className="eyebrow">Isolated guests. Observable systems.</span><h1>Experiment control room<span className="accent">.</span></h1><p>Configure a workload, trace the bus, and measure what actually happened.</p></div>
      <div className="title-actions"><button onClick={togglePause} aria-pressed={paused}>{paused ? 'Resume live view' : 'Pause live view'}</button>
        <label className="checkbox"><input type="checkbox" checked={reduced} disabled={systemReduced} onChange={e => setMotionOff(e.target.checked)} />Reduced motion</label></div>
    </div>
    {(error || state.error || commandError || historyError || current?.error) && <div className="error" role="alert">{[error, state.error, commandError, historyError, current?.error].filter(Boolean).join(' · ')}</div>}
    {notice && <p className="notice" role="status">{notice}</p>}
    {paused && <p className="notice">VIEW PAUSED · Telemetry collection and the workload continue. Commands act on the current run, not this frozen view.</p>}
    <div className="workspace">
      <aside className="panel configuration">
        <div className="section-head"><div><span className="eyebrow">01 / Orchestrate</span><h2>Run configuration</h2></div><span className="badge">{current?.status || 'idle'}</span></div>
        <form onSubmit={start}>
          <fieldset disabled={Boolean(active || pending)}><div className="fields">
            {fields.map(field => <label key={field.key}>{field.label}<input type="number" min={field.min} max={field.max} step={1} required value={Number(config[field.key])} onChange={e => setConfig({ ...config, [field.key]: e.target.value === '' ? '' : e.target.valueAsNumber } as RunConfig)} /></label>)}
            <label>Payload format<select value={config.payload_format} onChange={e => setConfig({ ...config, payload_format: e.target.value as RunConfig['payload_format'] })}><option value="bytes">Plain bytes</option><option value="json">JSON object</option></select></label>
          </div>
            <label className="checkbox"><input type="checkbox" checked={config.message_trace_enabled} onChange={e => setConfig({ ...config, message_trace_enabled: e.target.checked })} />Retain message trace · up to 8 MiB</label>
          </fieldset>
          <p className="hint">Each signal visits every other guest and returns to its origin. Health checks recover unhealthy guests within the restart budget. Sampling cadence is requested, not hard real-time.</p>
          <div className="actions"><button className="primary" disabled={!connected || Boolean(active || pending)}>{pending === 'Start' ? 'Starting…' : '▶ Start experiment'}</button>
            <button type="button" className="danger" disabled={!connected || !active || current?.status === 'stopping' || Boolean(pending)} onClick={() => void command('/api/stop', 'Stop')}>{current?.status === 'stopping' ? 'Stopping…' : '■ Stop'}</button></div>
        </form>
        <div className="config-note"><strong>Runtime boundaries</strong><p>Host RSS is not guest Wasm memory. Guest busy time is wall time, not CPU utilization. Destination enqueue does not prove message processing.</p></div>
      </aside>
      <div className="live-column">
        <section className="panel overview"><div className="section-head"><div><span className="eyebrow">02 / Observe</span><h2>Live pulse</h2></div><span className="badge">{view.current_run?.id || 'Awaiting run'}</span></div>
          <div className="cards">
            {[['Latest batch', latest?.latest_latency_us == null ? null : latest.latest_latency_us / 1000, 'ms'], ['Batch rate', latest?.exchanges_per_second, '/s'], ['Host RSS', latest ? latest.rss_kb / 1024 : null, 'MiB'], ['Completed trips', latest?.trips_total, 'trips']].map(([label, number, unit]) =>
              <div className="metric-card" key={String(label)}><span>{label}</span><strong>{fmt(number as number | null)}<small>{unit}</small></strong></div>)}
          </div>
          <div className="pulse-details"><span>CPU {fmt(latest?.cpu_percent)}%</span><span>Threads {fmt(latest?.threads, 0)}</span><span>Exchanges {fmt(latest?.exchanges_total, 0)}</span><span>Observed interval {fmt(lastInterval, 0)} ms</span><span>Last sample {latest ? date(latest.timestamp_ms) : '—'}</span></div>
          {latest?.latency_window && <p className="hint">Server completed-batch window · n={latest.latency_window.count} · p50 {fmt(milliseconds(latest.latency_window.p50_us))} / p95 {fmt(milliseconds(latest.latency_window.p95_us))} / p99 {fmt(milliseconds(latest.latency_window.p99_us))} ms. Bounded measurements, not sample copies.</p>}
          {latest?.routing && <p className="hint">Routing totals · accepted {latest.routing.accepted} · enqueued {latest.routing.delivered} · failed {latest.routing.failed} · observer dropped {latest.routing.dropped}</p>}
          {latest && latest.routing == null && <p className="hint">Routing totals unavailable for this sample. Older retained files may not include routing instrumentation.</p>}
        </section>
        <CommunicationGraph modules={modules} count={view.current_run?.config.module_count ?? config.module_count} events={filteredEvents} animationEvents={view.animationEvents.filter(e => (stage === 'all' || e.stage === stage) && (kind === 'all' || e.kind === kind) && (moduleId === 'all' || e.from === moduleId || e.to === moduleId))} reduced={reduced} live={connected && !paused && view.current_run?.status === 'running'} />
      </div>
    </div>
    <section className="panel telemetry-controls"><div className="section-head"><div><span className="eyebrow">03 / Measure</span><h2>Telemetry workbench</h2></div><div className="toolbar">
      <label>Time window<select value={windowMs} onChange={e => setWindowMs(Number(e.target.value))}><option value={15000}>15 seconds</option><option value={60000}>1 minute</option><option value={300000}>5 minutes</option><option value={900000}>15 minutes</option><option value={0}>All retained</option></select></label>
      <label>Guest filter<select value={moduleId} onChange={e => setModuleId(e.target.value)}><option value="all">All guests</option>{[...new Set([...modules.map(m => m.id), ...chartRuns.flatMap(r => r.samples.at(-1)?.modules.map(m => m.id) ?? [])])].map(id => <option key={id}>{id}</option>)}</select></label>
    </div></div>
      <div className="metric-toggles">{(Object.keys(metrics) as Metric[]).map(metric => <label className="checkbox" key={metric}><input type="checkbox" checked={visible.includes(metric)} onChange={e => setVisible(e.target.checked ? [...visible, metric] : visible.filter(m => m !== metric))} /><span style={{ color: metrics[metric].color }}>{metrics[metric].label}</span></label>)}</div>
      <p className="hint">Drag chart zoom handles or scroll inside charts. Comparisons align by run elapsed seconds. Rates use actual sample intervals and suppress counter-reset spikes. {selectedRuns.length ? 'Historical data selected; live pulse and graph remain separate.' : 'Showing bounded live / latest-run samples.'}</p>
    </section>
    <div className="charts">{visible.map(metric => <MetricChart key={metric} metric={metric} runs={chartRuns} windowMs={windowMs} moduleId={moduleId} reduced={reduced} />)}
      {!selectedRuns.length && <BatchChart batches={view.batches} windowMs={windowMs} reduced={reduced} />}</div>
    <section className="panel"><div className="section-head"><div><span className="eyebrow">Guest stores</span><h2>Health & resource ledger</h2></div><span className="hint">Kill controls target the active run</span></div>
      <div className="table-wrap"><table><thead><tr>{['Module', 'State / health', 'Restarts', 'Received', 'Sent', 'Busy wall ms', 'Memory MiB', 'Peak MiB', 'Action'].map(h => <th key={h}>{h}</th>)}</tr></thead><tbody>
        {modules.filter(m => moduleId === 'all' || m.id === moduleId).map(m => <tr key={m.id}><td><strong>{m.id}</strong></td><td>{m.state} / {m.health || 'unknown'}</td><td>{m.restart_count ?? 0}</td><td>{fmt(m.messages_received, 0)}</td><td>{fmt(m.messages_sent, 0)}</td><td>{fmt(m.busy_micros / 1000)}</td><td>{fmt(m.memory_bytes / 1048576)}</td><td>{fmt(m.peak_memory_bytes / 1048576)}</td><td><button className="danger small" disabled={!connected || current?.status !== 'running' || Boolean(pending) || view.current_run?.id !== current?.id} onClick={() => void command(`/api/guests/${encodeURIComponent(m.id)}/kill`, `Kill ${m.id}`)}>Kill {m.id}</button></td></tr>)}
      </tbody></table></div>{!modules.length && <p className="empty">Guest metrics appear when a run starts.</p>}
    </section>
    <section className="panel events"><div className="section-head"><div><span className="eyebrow">04 / Inspect</span><h2>Observed routing events</h2></div><span className="badge">LIVE ONLY · {view.events.length}/{EVENT_LIMIT}</span></div>
      <div className="toolbar"><label>Stage<select value={stage} onChange={e => setStage(e.target.value)}><option value="all">All stages</option><option>accepted</option><option>delivered</option><option>failed</option></select></label>
        <label>Message kind<select value={kind} onChange={e => setKind(e.target.value)}><option value="all">All kinds</option>{kinds.map(k => <option key={k}>{k}</option>)}</select></label>
        <label className="search">Find envelope / endpoint<input type="search" value={search} onChange={e => setSearch(e.target.value)} placeholder="Message ID, guest or failure…" /></label></div>
      <div className="loss-counters"><span>Observer dropped <b>{view.observerDropped}</b></span><span>Browser evicted <b>{view.browserDropped}</b></span><span>Stream gap lost <b>{view.gapDropped}</b></span><span>Animation cap suppressed <b>{view.animationSuppressed}</b></span></div>
      <p className="hint">Showing latest 100 of {filteredEvents.length} filtered retained observations. Metadata only; message IDs identify envelopes, not complete trips. Resync replaces buffers and buffer-specific counters; stream-gap loss remains session-cumulative.</p>
      <div className="table-wrap event-scroll"><table><thead><tr>{['Time', 'Envelope', 'Path (via host)', 'Kind', 'Bytes', 'Stage'].map(h => <th key={h}>{h}</th>)}</tr></thead><tbody>
        {displayEvents.map((event, i) => <tr key={`${event.message_id}:${event.stage}:${event.timestamp_ms}:${i}`}><td>{new Date(event.timestamp_ms).toLocaleTimeString()}</td><td><button className="text-button" onClick={() => setInspected(event)}>{event.message_id}</button></td><td>{event.from} → host → {event.to}</td><td style={{ color: kindColor(event.kind) }}>{event.kind}</td><td>{event.payload_bytes}</td><td><span className={`stage ${event.stage}`}>{event.stage}</span></td></tr>)}
      </tbody></table></div>
      {!displayEvents.length && <p className="empty">No matching live observations. Historical files do not contain traffic replay.</p>}
      {inspected && <div className="inspection"><div className="section-head"><strong>Envelope {inspected.message_id}</strong><button onClick={() => setInspected(null)}>Close inspection</button></div><p>{date(inspected.timestamp_ms)} · {inspected.from} → host → {inspected.to} · {inspected.kind} · {inspected.payload_bytes} bytes · {inspected.stage}</p><p>{inspected.error || (inspected.stage === 'accepted' ? 'Accepted by the host bus; destination delivery has not been proven by this observation.' : 'Enqueued at the destination; guest processing has not been proven by this observation.')}</p></div>}
    </section>
    <section className="panel history"><div className="section-head"><div><span className="eyebrow">05 / Compare</span><h2>Retained runs</h2></div><button onClick={() => { setSelectedRuns([]); setHistoryError(''); }}>Return to live charts</button></div>
      <form className="toolbar" onSubmit={e => { e.preventDefault(); setHistory({}); setQueryRevision(n => n + 1); }}>
        <label>From elapsed seconds<input type="number" min={0} value={fromSeconds} onChange={e => setFromSeconds(e.target.value)} placeholder="First retained" /></label>
        <label>To elapsed seconds<input type="number" min={Number(fromSeconds) || 0} value={toSeconds} onChange={e => setToSeconds(e.target.value)} placeholder="Last retained" /></label>
        <button disabled={!selectedRuns.length || loadingHistory}>Apply / refresh range</button><span className="hint" role="status">{loadingHistory ? 'Loading retained samples…' : `${selectedRuns.length}/3 selected`}</span>
      </form>
      <p className="hint">At most 10,000 samples/run per query. Retention or compaction may leave gaps. History contains sampled metrics and optional saved batch-window summaries, not live traffic or individual-batch distributions.</p>
      <div className="table-wrap"><table><thead><tr>{['Compare', 'Run / start', 'Status', 'Configuration', 'Coverage', 'Export'].map(h => <th key={h}>{h}</th>)}</tr></thead><tbody>
        {runs.map(run => <tr key={run.id}><td><input aria-label={`Compare run ${run.id}`} type="checkbox" checked={selectedRuns.includes(run.id)} disabled={!selectedRuns.includes(run.id) && selectedRuns.length >= 3} onChange={e => { setHistoryError(''); setSelectedRuns(e.target.checked ? [...selectedRuns, run.id] : selectedRuns.filter(id => id !== run.id)); }} /></td><td><strong>{run.id}</strong><small className="block">{date(run.started_at_ms)}</small></td><td><span className="badge">{run.status}</span>{run.error && <small className="danger-text block">{run.error}</small>}</td><td>{run.config.module_count} guests · {run.config.payload_bytes} B · {run.config.payload_format}<small className="block">{run.config.sample_interval_ms} ms sampling · {run.config.round_trips} trips / module</small></td><td>{history[run.id] ? <>{history[run.id].samples.length} loaded / {history[run.id].retained_samples} retained{history[run.id].limited && <small className="danger-text block">Query limited</small>}</> : 'Select to query'}</td><td><div className="export-links"><a href={`/api/runs/${encodeURIComponent(run.id)}/export?format=json`} download>JSON ↗</a><a href={`/api/runs/${encodeURIComponent(run.id)}/export?format=csv`} download>CSV ↗</a></div></td></tr>)}
      </tbody></table></div>{!runs.length && <p className="empty">No retained experiments yet. Start a run to create telemetry.</p>}
      {observedRun && <p className="hint">Chart baseline: {observedRun.id} · {date(observedRun.started_at_ms)}. Export includes retained configuration and telemetry, not browser event buffers.</p>}
    </section>
    <footer><span>WASM / LAB</span><span>Local dependencies · WebSocket telemetry · Bounded observation</span></footer>
  </main>;
}
