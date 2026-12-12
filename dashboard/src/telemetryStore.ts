import { useEffect, useRef, useState } from 'react';
import { initialStore, reducer, type Action, type Store } from './store';
import type { Envelope } from './types';

export type FrameKind = Envelope['type'];
/** Mutable, framework-free telemetry buffer. Ingestion never renders; sections pull on their own cadence. */
export class TelemetryStore {
  private state: Store = initialStore;
  version = 0;
  readonly frames: Record<FrameKind, number> = { snapshot: 0, run: 0, sample: 0, traffic: 0, batch: 0, gap: 0 };
  trafficEvents = 0;
  get(): Store { return this.state; }
  dispatch(action: Action) {
    if (action.type === 'message') {
      this.frames[action.message.type]++;
      if (action.message.type === 'traffic') this.trafficEvents += action.message.data.events.length;
    }
    const next = reducer(this.state, action);
    if (next !== this.state) { this.state = next; this.version++; }
  }
}

export function shallowEqual(a: unknown, b: unknown): boolean {
  if (Object.is(a, b)) return true;
  if (!a || !b || typeof a !== 'object' || typeof b !== 'object' || Array.isArray(a) || Array.isArray(b)) return false;
  const left = Object.keys(a), right = Object.keys(b);
  return left.length === right.length &&
    left.every(key => Object.is((a as Record<string, unknown>)[key], (b as Record<string, unknown>)[key]));
}

/**
 * Reads a slice of the store on an independent timer. The section re-renders only when its refresh tick
 * fires *and* the selected slice changed (shallow compare), so unrelated streams never repaint it.
 * `refreshMs <= 0` or `frozen` holds the last value.
 */
export function useSlice<T>(store: TelemetryStore, select: (state: Store) => T, refreshMs: number, frozen = false): T {
  const selectRef = useRef(select);
  selectRef.current = select;
  const [value, setValue] = useState(() => select(store.get()));
  useEffect(() => {
    if (frozen || refreshMs <= 0) return;
    let seen = -1;
    const tick = () => {
      if (store.version === seen) return;
      seen = store.version;
      const next = selectRef.current(store.get());
      setValue(previous => shallowEqual(previous, next) ? previous : next);
    };
    tick();
    const timer = setInterval(tick, refreshMs);
    return () => clearInterval(timer);
  }, [store, refreshMs, frozen]);
  return value;
}
