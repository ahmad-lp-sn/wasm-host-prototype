import { useCallback, useEffect, useMemo, useState, type FormEvent } from 'react';
import { metrics, type Metric } from './Charts';
import { useTelemetry, readJson } from './useTelemetry';
import { boundedSamples, HISTORY_SAMPLE_LIMIT, type Store } from './store';
import { useRefreshSettings } from './refresh';
import { useSlice } from './telemetryStore';
import { ChartsSection, date, EventsSection, GraphSection, GuestSection, HistogramSection, PulseSection, RefreshPanel, type EventFilter } from './sections';
import { defaultConfig, type RunConfig, type HistoryResponse } from './types';

const fields: { key: keyof RunConfig; label: string; min: number; max: number }[] = [
  { key: 'module_count', label: 'Signal modules', min: 2, max: 16 },
  { key: 'payload_bytes', label: 'Payload · bytes', min: 12, max: 1024 },
  { key: 'round_trips', label: 'Trips / module / batch', min: 1, max: 1000 },
  { key: 'exchange_interval_ms', label: 'Exchange interval · ms', min: 10, max: 5000 },
  { key: 'sample_interval_ms', label: 'Sample interval · ms', min: 50, max: 10000 },
  { key: 'traffic_batch_ms', label: 'Traffic batch interval · ms', min: 50, max: 1000 },
  { key: 'auto_stop_minutes', label: 'Auto-stop · minutes (0 = off)', min: 0, max: 1440 },
  { key: 'memory_mib', label: 'Guest memory cap · MiB', min: 1, max: 1024 },
  { key: 'max_table_elements', label: 'Table element cap', min: 1, max: 100000 },
  { key: 'health_check_interval_secs', label: 'Health interval · seconds', min: 1, max: 60 },
  { key: 'max_restarts_per_guest', label: 'Restart attempts / guest', min: 0, max: 100 },
  { key: 'epoch_interval_ms', label: 'Epoch interval · ms', min: 1, max: 1000 },
  { key: 'call_timeout_ms', label: 'Guest call timeout · ms', min: 10, max: 60000 },
];
const selectControl = (s: Store) => ({ current_run: s.current_run, recent_runs: s.recent_runs, ready: s.ready, resync: s.resync, error: s.error });
const selectModuleIds = (s: Store) => (s.samples.at(-1)?.modules.map(m => m.id) ?? []).join('|');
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
  const { store, connection, error } = useTelemetry();
  const { settings: rates, setSection, applyAll, reset } = useRefreshSettings();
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
  const [selectedRuns, setSelectedRuns] = useState<string[]>([]);
  const [history, setHistory] = useState<Record<string, HistoryResponse>>({});
  const [historyError, setHistoryError] = useState('');
  const [loadingHistory, setLoadingHistory] = useState(false);
  const [fromSeconds, setFromSeconds] = useState('');
  const [toSeconds, setToSeconds] = useState('');
  const [queryRevision, setQueryRevision] = useState(0);
  const [eventFilter, setEventFilter] = useState({ stage: 'all', kind: 'all', search: '' });
  const patchFilter = useCallback((patch: Partial<EventFilter>) => setEventFilter(f => ({ ...f, ...patch })), []);
  // Run status drives commands, so it refreshes quickly; it changes rarely and only re-renders on change.
  const state = useSlice(store, selectControl, 250);
  const moduleIds = useSlice(store, selectModuleIds, rates.tables || 2000, paused);
  const filter = useMemo((): EventFilter => ({ ...eventFilter, moduleId }), [eventFilter, moduleId]);
  const current = state.current_run;
  const active = current?.status === 'running' || current?.status === 'stopping';
  const connected = connection === 'Live' && state.ready && !state.resync;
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
  const guestIds = useMemo(() => [...new Set([
    ...(moduleIds ? moduleIds.split('|') : []),
    ...selectedRuns.flatMap(id => history[id]?.samples.at(-1)?.modules.map(m => m.id) ?? []),
  ])], [moduleIds, selectedRuns, history]);
  async function command(path: string, name: string, body?: unknown) {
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
  const togglePause = () => setPaused(!paused);
  const canKill = useCallback((runId: string | undefined) => connected && current?.status === 'running' && !pending && runId === current?.id,
    [connected, current, pending]);
  const kill = useCallback((id: string) => void command(`/api/guests/${encodeURIComponent(id)}/kill`, `Kill ${id}`), []);
  const applySampling = useCallback((sample_interval_ms: number, traffic_batch_ms: number) =>
    void command('/api/sampling', 'Sampling', { sample_interval_ms, traffic_batch_ms }), []);
  const observedRun = selectedRuns.length ? history[selectedRuns[0]]?.run : current ?? state.recent_runs[0];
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
    {paused && <p className="notice">VIEW PAUSED · Every section is held. Telemetry collection, WebSocket buffering, and the workload continue. Commands act on the current run, not this frozen view.</p>}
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
        <PulseSection store={store} refreshMs={rates.pulse} frozen={paused} />
        <GraphSection store={store} refreshMs={rates.graph} frozen={paused} filter={filter} reduced={reduced} connected={connected} fallbackCount={config.module_count} />
      </div>
    </div>
    <RefreshPanel store={store} settings={rates} setSection={setSection} applyAll={applyAll} reset={reset} run={current} connected={connected} pending={pending} applySampling={applySampling} />
    <section className="panel telemetry-controls"><div className="section-head"><div><span className="eyebrow">03 / Measure</span><h2>Telemetry workbench</h2></div><div className="toolbar">
      <label>Time window<select value={windowMs} onChange={e => setWindowMs(Number(e.target.value))}><option value={15000}>15 seconds</option><option value={60000}>1 minute</option><option value={300000}>5 minutes</option><option value={900000}>15 minutes</option><option value={0}>All retained</option></select></label>
      <label>Guest filter<select value={moduleId} onChange={e => setModuleId(e.target.value)}><option value="all">All guests</option>{guestIds.map(id => <option key={id}>{id}</option>)}</select></label>
    </div></div>
      <div className="metric-toggles">{(Object.keys(metrics) as Metric[]).map(metric => <label className="checkbox" key={metric}><input type="checkbox" checked={visible.includes(metric)} onChange={e => setVisible(e.target.checked ? [...visible, metric] : visible.filter(m => m !== metric))} /><span style={{ color: metrics[metric].color }}>{metrics[metric].label}</span></label>)}</div>
      <p className="hint">Drag chart zoom handles or scroll inside charts. Comparisons align by run elapsed seconds. Rates use actual sample intervals and suppress counter-reset spikes. {selectedRuns.length ? 'Historical data selected; live pulse and graph remain separate.' : 'Showing bounded live / latest-run samples.'}</p>
    </section>
    <div className="charts"><ChartsSection store={store} refreshMs={rates.charts} frozen={paused} visible={visible} windowMs={windowMs} moduleId={moduleId} reduced={reduced} selectedRuns={selectedRuns} history={history} />
      {!selectedRuns.length && <HistogramSection store={store} refreshMs={rates.histogram} frozen={paused} windowMs={windowMs} reduced={reduced} />}</div>
    <GuestSection store={store} refreshMs={rates.tables} frozen={paused} moduleId={moduleId} canKill={canKill} onKill={kill} />
    <EventsSection store={store} refreshMs={rates.events} frozen={paused} filter={filter} setFilter={patchFilter} />
    <section className="panel history"><div className="section-head"><div><span className="eyebrow">05 / Compare</span><h2>Retained runs</h2></div><button onClick={() => { setSelectedRuns([]); setHistoryError(''); }}>Return to live charts</button></div>
      <form className="toolbar" onSubmit={e => { e.preventDefault(); setHistory({}); setQueryRevision(n => n + 1); }}>
        <label>From elapsed seconds<input type="number" min={0} value={fromSeconds} onChange={e => setFromSeconds(e.target.value)} placeholder="First retained" /></label>
        <label>To elapsed seconds<input type="number" min={Number(fromSeconds) || 0} value={toSeconds} onChange={e => setToSeconds(e.target.value)} placeholder="Last retained" /></label>
        <button disabled={!selectedRuns.length || loadingHistory}>Apply / refresh range</button><span className="hint" role="status">{loadingHistory ? 'Loading retained samples…' : `${selectedRuns.length}/3 selected`}</span>
      </form>
      <p className="hint">At most 10,000 samples/run per query. Retention or compaction may leave gaps. History contains sampled metrics and optional saved batch-window summaries, not live traffic or individual-batch distributions.</p>
      <div className="table-wrap"><table><thead><tr>{['Compare', 'Run / start', 'Status', 'Configuration', 'Coverage', 'Export'].map(h => <th key={h}>{h}</th>)}</tr></thead><tbody>
        {runs.map(run => <tr key={run.id}><td><input aria-label={`Compare run ${run.id}`} type="checkbox" checked={selectedRuns.includes(run.id)} disabled={!selectedRuns.includes(run.id) && selectedRuns.length >= 3} onChange={e => { setHistoryError(''); setSelectedRuns(e.target.checked ? [...selectedRuns, run.id] : selectedRuns.filter(id => id !== run.id)); }} /></td><td><strong>{run.id}</strong><small className="block">{date(run.started_at_ms)}</small></td><td><span className="badge">{run.status}</span>{run.error && <small className="danger-text block">{run.error}</small>}</td><td>{run.config.module_count} guests · {run.config.payload_bytes} B · {run.config.payload_format}<small className="block">{run.config.sample_interval_ms} ms sampling · {run.config.traffic_batch_ms ?? 50} ms traffic · {run.config.round_trips} trips / module</small></td><td>{history[run.id] ? <>{history[run.id].samples.length} loaded / {history[run.id].retained_samples} retained{history[run.id].limited && <small className="danger-text block">Query limited</small>}</> : 'Select to query'}</td><td><div className="export-links"><a href={`/api/runs/${encodeURIComponent(run.id)}/export?format=json`} download>JSON ↗</a><a href={`/api/runs/${encodeURIComponent(run.id)}/export?format=csv`} download>CSV ↗</a></div></td></tr>)}
      </tbody></table></div>{!runs.length && <p className="empty">No retained experiments yet. Start a run to create telemetry.</p>}
      {observedRun && <p className="hint">Chart baseline: {observedRun.id} · {date(observedRun.started_at_ms)}. Export includes retained configuration and telemetry, not browser event buffers.</p>}
    </section>
    <footer><span>WASM / LAB</span><span>Local dependencies · WebSocket telemetry · Bounded observation</span></footer>
  </main>;
}
