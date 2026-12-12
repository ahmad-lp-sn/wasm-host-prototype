import { useCallback, useState } from 'react';

export const sections = {
  pulse: { label: 'Live pulse KPIs', default: 500 },
  graph: { label: 'Communication graph', default: 250 },
  charts: { label: 'Metric charts', default: 1000 },
  histogram: { label: 'Batch histogram', default: 2000 },
  events: { label: 'Routing events', default: 1000 },
  tables: { label: 'Guest & run tables', default: 2000 },
} as const;
export type Section = keyof typeof sections;
export type RefreshSettings = Record<Section, number>;
export const refreshOptions = [0, 100, 250, 500, 1000, 2000, 5000] as const;
export const STORAGE_KEY = 'wasm-lab.refresh.v1';
export const defaultRefresh = Object.fromEntries(
  Object.entries(sections).map(([key, meta]) => [key, meta.default])) as RefreshSettings;
export const refreshLabel = (ms: number) => ms <= 0 ? 'Paused' : ms < 1000 ? `${ms} ms` : `${ms / 1000} s`;

export function parseRefresh(raw: string | null): RefreshSettings {
  const settings = { ...defaultRefresh };
  try {
    const stored = JSON.parse(raw ?? '{}') as Record<string, unknown>;
    for (const key of Object.keys(sections) as Section[]) {
      const value = stored[key];
      if (typeof value === 'number' && (refreshOptions as readonly number[]).includes(value)) settings[key] = value;
    }
  } catch { /* corrupted settings fall back to defaults */ }
  return settings;
}

export function useRefreshSettings() {
  const [settings, setSettings] = useState<RefreshSettings>(() => parseRefresh(localStorage.getItem(STORAGE_KEY)));
  const update = useCallback((next: RefreshSettings) => {
    setSettings(next);
    try { localStorage.setItem(STORAGE_KEY, JSON.stringify(next)); } catch { /* storage may be unavailable */ }
  }, []);
  const setSection = useCallback((section: Section, ms: number) => update({ ...settings, [section]: ms }), [settings, update]);
  const applyAll = useCallback((ms: number) => update(Object.fromEntries(
    Object.keys(sections).map(key => [key, ms])) as RefreshSettings), [update]);
  const reset = useCallback(() => update({ ...defaultRefresh }), [update]);
  return { settings, setSection, applyAll, reset };
}
