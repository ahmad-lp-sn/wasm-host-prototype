import type { Batch, Envelope, MetricSample, RoutingObservation, Snapshot } from './types';

export const SAMPLE_LIMIT = 2000;
export const HISTORY_SAMPLE_LIMIT = 10000;
export const EVENT_LIMIT = 2000;
export const ANIMATION_LIMIT = 32;
export interface Store extends Snapshot {
  watermark: number; ready: boolean; resync: boolean; error: string;
  events: RoutingObservation[]; animationEvents: RoutingObservation[]; batches: Batch[];
  observerDropped: number; browserDropped: number; gapDropped: number; animationSuppressed: number;
}
export const initialStore: Store = {
  current_run: null, recent_runs: [], samples: [], watermark: -1, ready: false,
  resync: false, error: '', events: [], animationEvents: [], batches: [],
  observerDropped: 0, browserDropped: 0, gapDropped: 0, animationSuppressed: 0,
};
export type Action = { type: 'message'; message: Envelope } | { type: 'bootstrap' } | { type: 'fallback'; data: Snapshot };

export function boundedSamples(samples: MetricSample[], runId?: string, limit = SAMPLE_LIMIT): MetricSample[] {
  const unique = new Map<string, MetricSample>();
  for (const sample of samples) {
    if (!runId || sample.run_id === runId) unique.set(`${sample.run_id}:${sample.timestamp_ms}`, sample);
  }
  return [...unique.values()].sort((a, b) => a.timestamp_ms - b.timestamp_ms).slice(-limit);
}
export function reducer(state: Store, action: Action): Store {
  if (action.type === 'bootstrap') return { ...state, ready: false, resync: false };
  if (action.type === 'fallback') {
    if (state.ready) return state;
    return { ...state, ...action.data, samples: boundedSamples(action.data.samples) };
  }
  const message = action.message;
  if (message.type === 'gap') return {
    ...state, resync: true, error: `Telemetry gap: ${message.data.reason}`,
    watermark: Math.max(state.watermark, message.sequence),
    gapDropped: state.gapDropped + message.data.dropped,
  };
  if (message.type === 'snapshot') {
    if (state.ready && !state.resync && message.sequence <= state.watermark) return state;
    return {
      ...initialStore, ...message.data, ready: true,
      watermark: Math.max(message.sequence, message.data.sequence ?? message.sequence),
      gapDropped: state.gapDropped,
      samples: boundedSamples(message.data.samples, message.data.current_run?.id),
    };
  }
  if (!state.ready || message.sequence <= state.watermark || state.resync) return state;
  const next = { ...state, watermark: message.sequence };
  if (message.type === 'run') {
    const changed = state.current_run?.id !== message.data.current_run?.id;
    return {
      ...next, ...message.data,
      samples: boundedSamples(message.data.samples, message.data.current_run?.id),
      events: changed ? [] : state.events, batches: changed ? [] : state.batches,
      animationEvents: changed ? [] : state.animationEvents,
      observerDropped: changed ? 0 : state.observerDropped,
      browserDropped: changed ? 0 : state.browserDropped,
      animationSuppressed: changed ? 0 : state.animationSuppressed,
    };
  }
  if (message.data.run_id !== state.current_run?.id) return next;
  if (message.type === 'sample') {
    const last = state.samples.at(-1);
    const ordered = !last || (last.run_id === message.data.run_id && last.timestamp_ms < message.data.timestamp_ms);
    return {
      ...next, samples: ordered
        ? [...state.samples, message.data].slice(-SAMPLE_LIMIT)
        : boundedSamples([...state.samples, message.data], message.data.run_id),
    };
  }
  if (message.type === 'batch') return { ...next, batches: [...state.batches, message.data].slice(-2000) };
  const events = [...state.events, ...message.data.events];
  return {
    ...next, events: events.slice(-EVENT_LIMIT), animationEvents: message.data.events.slice(-ANIMATION_LIMIT),
    observerDropped: state.observerDropped + message.data.dropped,
    browserDropped: state.browserDropped + Math.max(0, events.length - EVENT_LIMIT),
    animationSuppressed: state.animationSuppressed + Math.max(0, message.data.events.length - ANIMATION_LIMIT),
  };
}
export function counterRate(current: number, previous: number, elapsedMs: number): number {
  return elapsedMs > 0 && current >= previous ? (current - previous) * 1000 / elapsedMs : 0;
}
export const demoSteps = [
  'Configure isolated stores', 'Start guests through host', 'Forward signal through host bus',
  'Return signal / complete trip', 'Heartbeat / health check', 'Kill / recover a guest',
];
export function demoReducer(state: { step: number; playing: boolean }, action: 'step' | 'toggle' | 'reset') {
  if (action === 'toggle') return { ...state, playing: !state.playing };
  if (action === 'reset') return { step: 0, playing: false };
  return { ...state, step: (state.step + 1) % demoSteps.length };
}
