import { describe, expect, it } from 'vitest';
import { boundedSamples, counterRate, demoReducer, EVENT_LIMIT, HISTORY_SAMPLE_LIMIT, initialStore, reducer, SAMPLE_LIMIT } from './store';
import { TelemetryStore, shallowEqual } from './telemetryStore';
import { downsampleMinMax, type Point } from './downsample';
import { defaultRefresh, parseRefresh } from './refresh';
import { defaultConfig, type Envelope, type MetricSample, type RunRecord, type RoutingObservation } from './types';

const run: RunRecord = { id: 'one', status: 'running', config: defaultConfig, started_at_ms: 1000, stopped_at_ms: null, error: null };
const sample = (timestamp: number, runId = 'one'): MetricSample => ({
  run_id: runId, timestamp_ms: timestamp, latest_latency_us: null, exchanges_total: 0,
  exchanges_per_second: 0, rss_kb: 0, cpu_ms: 0, cpu_percent: 0, threads: 0, modules: [],
});
const snapshot = (sequence = 10): Envelope => ({ version: 1, type: 'snapshot', sequence, data: { sequence, current_run: run, recent_runs: [], samples: [sample(1000)] } });
const send = (state = initialStore, message = snapshot()) => reducer(state, { type: 'message', message });
describe('authoritative streaming reducer', () => {
  it('replaces bootstrap state and ignores stale envelopes', () => {
    const state = send();
    expect(send(state, { version: 1, sequence: 9, type: 'sample', data: sample(2000) })).toBe(state);
    expect(send(state, snapshot(9))).toBe(state);
    const reconnect = reducer(state, { type: 'bootstrap' });
    expect(send(reconnect, snapshot(2)).watermark).toBe(2);
    expect(send(reconnect, snapshot(2)).samples).toHaveLength(1);
  });
  it('honors snapshot watermark and blocks incremental data until resync', () => {
    const message = snapshot();
    if (message.type !== 'snapshot') throw new Error();
    message.data.sequence = 12;
    const state = send(initialStore, message);
    expect(state.watermark).toBe(12);
    const gap = send(state, { version: 1, sequence: 13, type: 'gap', data: { reason: 'lagged', dropped: 8 } });
    expect(gap.resync).toBe(true);
    expect(gap.gapDropped).toBe(8);
    expect(send(gap, { version: 1, sequence: 14, type: 'sample', data: sample(2000) })).toBe(gap);
    const synced = send(gap, snapshot(15));
    expect(synced.resync).toBe(false);
    expect(synced.samples).toEqual([sample(1000)]);
  });
  it('handles gap control frames before deduplication, including repeated or older watermarks', () => {
    const state = send();
    const gap = send(state, { version: 1, sequence: 10, type: 'gap', data: { reason: 'lagged', dropped: 8 } });
    expect(gap.resync).toBe(true);
    expect(gap.gapDropped).toBe(8);
    const older = send(gap, { version: 1, sequence: 9, type: 'gap', data: { reason: 'traffic lost', dropped: 3 } });
    expect(older.gapDropped).toBe(11);
    expect(older.watermark).toBe(10);
    expect(send(older, snapshot(10)).resync).toBe(false);
    expect(send(older, snapshot(10)).gapDropped).toBe(11);
  });
  it('uses the run frame sequence even when data sequence lags by one', () => {
    const state = send(send(), { version: 1, sequence: 11, type: 'run', data: { sequence: 10, current_run: run, recent_runs: [], samples: [sample(1001)] } });
    expect(state.watermark).toBe(11);
    expect(send(state, { version: 1, sequence: 11, type: 'sample', data: sample(1002) })).toBe(state);
  });
  it('deduplicates samples only by run and timestamp and bounds retention', () => {
    const sameTime = boundedSamples([sample(1), sample(1, 'two'), sample(1)]);
    expect(sameTime).toHaveLength(2);
    const state = send();
    const next = send(state, { version: 1, sequence: 11, type: 'sample', data: sample(1001) });
    expect(next.samples).toHaveLength(2);
    const many = boundedSamples(Array.from({ length: SAMPLE_LIMIT + 2 }, (_, i) => sample(i)));
    expect(many).toHaveLength(SAMPLE_LIMIT);
    expect(many[0].timestamp_ms).toBe(2);
    const history = boundedSamples(Array.from({ length: HISTORY_SAMPLE_LIMIT + 2 }, (_, i) => sample(i)), 'one', HISTORY_SAMPLE_LIMIT);
    expect(history).toHaveLength(HISTORY_SAMPLE_LIMIT);
  });
  it('isolates run samples, events, and completed batches', () => {
    let state = send();
    state = send(state, { version: 1, sequence: 11, type: 'batch', data: { run_id: 'one', latency_us: 2, timestamp_ms: 1100 } });
    expect(state.batches).toHaveLength(1);
    const foreign = send(state, { version: 1, sequence: 12, type: 'sample', data: sample(2000, 'two') });
    expect(foreign.samples).toEqual(state.samples);
    const changed = send(foreign, { version: 1, sequence: 13, type: 'run', data: { current_run: { ...run, id: 'two' }, recent_runs: [run], samples: [sample(2000, 'two'), sample(1000)] } });
    expect(changed.batches).toEqual([]);
    expect(changed.samples).toEqual([sample(2000, 'two')]);
  });
  it('bounds traffic and separately reports dropped, evicted, and suppressed events', () => {
    const event: RoutingObservation = { message_id: '18446744073709551615', from: 'a', to: 'b', kind: 'signal', payload_bytes: 12, timestamp_ms: 1000, stage: 'accepted' };
    const state = send(send(), { version: 1, sequence: 11, type: 'traffic', data: { run_id: 'one', events: Array.from({ length: EVENT_LIMIT + 5 }, () => event), dropped: 7 } });
    expect(state.events).toHaveLength(EVENT_LIMIT);
    expect(state.events[0].message_id).toBe(event.message_id);
    expect(state.observerDropped).toBe(7);
    expect(state.browserDropped).toBe(5);
    expect(state.animationSuppressed).toBe(EVENT_LIMIT + 5 - 32);
  });
  it('does not overwrite a live snapshot with a late HTTP fallback', () => {
    const state = send();
    expect(reducer(state, { type: 'fallback', data: { current_run: null, recent_runs: [], samples: [] } })).toBe(state);
  });
});
describe('rates and illustrative demo', () => {
  it('uses elapsed time and suppresses resets or zero intervals', () => {
    expect(counterRate(20, 10, 500)).toBe(20);
    expect(counterRate(2, 20, 500)).toBe(0);
    expect(counterRate(20, 10, 0)).toBe(0);
  });
  it('steps and pauses demo without changing authoritative telemetry', () => {
    const telemetry = send();
    const demo = demoReducer(demoReducer({ step: 0, playing: false }, 'toggle'), 'step');
    expect(demo).toEqual({ step: 1, playing: true });
    expect(demoReducer(demo, 'toggle')).toEqual({ step: 1, playing: false });
    expect(demoReducer({ step: 5, playing: false }, 'step').step).toBe(0);
    expect(telemetry).toEqual(send());
  });
});
describe('isolated section refresh support', () => {
  it('only bumps the store version when the authoritative state changes and counts frames', () => {
    const store = new TelemetryStore();
    store.dispatch({ type: 'message', message: snapshot() });
    const version = store.version;
    store.dispatch({ type: 'message', message: { version: 1, sequence: 9, type: 'sample', data: sample(2000) } });
    expect(store.version).toBe(version);
    expect(store.frames.sample).toBe(1);
    store.dispatch({ type: 'message', message: { version: 1, sequence: 11, type: 'sample', data: sample(2000) } });
    expect(store.version).toBe(version + 1);
  });
  it('keeps unchanged slices referentially stable so other sections skip repainting', () => {
    const state = send();
    const next = send(state, { version: 1, sequence: 11, type: 'sample', data: sample(2000) });
    expect(next.events).toBe(state.events);
    expect(next.batches).toBe(state.batches);
    expect(shallowEqual({ a: state.events, b: 1 }, { a: next.events, b: 1 })).toBe(true);
    expect(shallowEqual({ a: state.samples }, { a: next.samples })).toBe(false);
  });
  it('orders late samples while appending in-order samples', () => {
    let state = send(send(), { version: 1, sequence: 11, type: 'sample', data: sample(3000) });
    state = send(state, { version: 1, sequence: 12, type: 'sample', data: sample(2000) });
    expect(state.samples.map(s => s.timestamp_ms)).toEqual([1000, 2000, 3000]);
  });
  it('downsamples to a bounded size while preserving spikes and gaps', () => {
    const points: Point[] = Array.from({ length: 10000 }, (_, i) => [i, i === 4321 ? 999 : i === 7000 ? null : 1]);
    const reduced = downsampleMinMax(points, 1000);
    expect(reduced.length).toBeLessThanOrEqual(1500);
    expect(reduced.some(([, y]) => y === 999)).toBe(true);
    expect(reduced.some(([, y]) => y === null)).toBe(true);
    expect(reduced.map(([x]) => x)).toEqual([...reduced.map(([x]) => x)].sort((a, b) => a - b));
    expect(downsampleMinMax(points.slice(0, 10), 1000)).toHaveLength(10);
  });
  it('never exceeds the point budget and never draws across gaps', () => {
    const noisy: Point[] = Array.from({ length: 50000 }, (_, i) => [i, i % 7 === 3 ? null : Math.sin(i) * 100]);
    for (const budget of [1200, 1000, 37]) {
      const reduced = downsampleMinMax(noisy, budget);
      expect(reduced.length).toBeLessThanOrEqual(budget);
      for (let k = 1; k < reduced.length; k++) {
        const [ax, ay] = reduced[k - 1], [bx, by] = reduced[k];
        if (ay == null || by == null) continue;
        expect(noisy.slice(ax + 1, bx).some(([, y]) => y == null)).toBe(false);
      }
    }
    const dense: Point[] = Array.from({ length: 1201 }, (_, i) => [i, i % 2]);
    expect(downsampleMinMax(dense, 1200).length).toBeLessThanOrEqual(1200);
  });
  it('restores only valid persisted refresh rates', () => {
    expect(parseRefresh(null)).toEqual(defaultRefresh);
    expect(parseRefresh('not json')).toEqual(defaultRefresh);
    const parsed = parseRefresh(JSON.stringify({ charts: 5000, graph: 7, events: 0, unknown: 100 }));
    expect(parsed).toEqual({ ...defaultRefresh, charts: 5000, events: 0 });
  });
});
