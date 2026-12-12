import { memo, useEffect, useMemo, useRef } from 'react';
import * as echarts from 'echarts/core';
import { LineChart, BarChart } from 'echarts/charts';
import { GridComponent, TooltipComponent, LegendComponent, DataZoomComponent } from 'echarts/components';
import { CanvasRenderer } from 'echarts/renderers';
import { counterRate } from './store';
import { downsampleMinMax, type Point } from './downsample';
import type { Batch, MetricSample, RunRecord } from './types';

echarts.use([LineChart, BarChart, GridComponent, TooltipComponent, LegendComponent, DataZoomComponent, CanvasRenderer]);
export const metrics = {
  latency: { label: 'Latest completed batch', unit: 'ms', color: '#9eacff' },
  rate: { label: 'Batch throughput', unit: 'batches/s', color: '#5de4be' },
  rss: { label: 'Host resident memory', unit: 'MiB', color: '#efc880' },
  cpu: { label: 'Host CPU', unit: '%', color: '#fc9e94' },
  threads: { label: 'Host threads', unit: 'threads', color: '#8dd5ff' },
  guest: { label: 'Guest linear memory', unit: 'MiB', color: '#c9a2fa' },
  peak: { label: 'Guest peak memory', unit: 'MiB', color: '#f3a1d7' },
  sent: { label: 'Guest send rate', unit: 'messages/s', color: '#6bd4cf' },
  received: { label: 'Guest receive rate', unit: 'messages/s', color: '#a8d878' },
  busy: { label: 'Guest busy wall time', unit: 'ms/s', color: '#ecb178' },
  trips: { label: 'Completed trips', unit: 'trips', color: '#7cbaef' },
  exchanges: { label: 'Completed exchanges', unit: 'exchanges', color: '#b8c8e6' },
  routing: { label: 'Routing failures', unit: 'observations', color: '#ff8989' },
};
export type Metric = keyof typeof metrics;
function value(metric: Metric, sample: MetricSample, previous: MetricSample | undefined, moduleId: string) {
  const guests = sample.modules.filter(m => moduleId === 'all' || m.id === moduleId);
  const sum = (field: 'memory_bytes' | 'peak_memory_bytes') => guests.reduce((n, m) => n + m[field], 0) / 1048576;
  const rate = (field: 'messages_sent' | 'messages_received' | 'busy_micros') => guests.reduce((n, m) => {
    const old = previous?.modules.find(p => p.id === m.id);
    return n + (old && (old.restart_count ?? 0) === (m.restart_count ?? 0) ? counterRate(m[field], old[field], sample.timestamp_ms - previous!.timestamp_ms) : 0);
  }, 0);
  switch (metric) {
    case 'latency': return sample.latest_latency_us == null ? null : sample.latest_latency_us / 1000;
    case 'rate': return sample.exchanges_per_second;
    case 'rss': return sample.rss_kb / 1024;
    case 'cpu': return sample.cpu_percent;
    case 'threads': return sample.threads;
    case 'guest': return sum('memory_bytes');
    case 'peak': return sum('peak_memory_bytes');
    case 'sent': return rate('messages_sent');
    case 'received': return rate('messages_received');
    case 'busy': return rate('busy_micros') / 1000;
    case 'trips': return sample.trips_total ?? 0;
    case 'exchanges': return sample.exchanges_total;
    case 'routing': return sample.routing?.failed ?? null;
  }
}
export interface ChartRun { run: RunRecord; samples: MetricSample[] }
export const MAX_CHART_POINTS = 1200;
type Series = Record<string, unknown> & { id: string };
/**
 * Owns one ECharts instance. Structural options (axes, legend, zoom) are applied only when `base`
 * changes; data refreshes merge series by id, so zoom state survives and nothing re-initialises.
 */
function CanvasChart({ base, series, label, animate }: { base: echarts.EChartsCoreOption; series: Series[]; label: string; animate: boolean }) {
  const element = useRef<HTMLDivElement>(null);
  const instance = useRef<echarts.ECharts | undefined>(undefined);
  const latestSeries = useRef(series);
  latestSeries.current = series;
  useEffect(() => {
    const chart = echarts.init(element.current!, undefined, { renderer: 'canvas', devicePixelRatio: window.devicePixelRatio || 1 });
    instance.current = chart;
    const observer = new ResizeObserver(() => chart.resize());
    observer.observe(element.current!);
    return () => { observer.disconnect(); chart.dispose(); instance.current = undefined; };
  }, []);
  useEffect(() => {
    instance.current?.setOption({
      ...base, animation: animate, animationDuration: animate ? 300 : 0, animationDurationUpdate: animate ? 200 : 0,
      series: latestSeries.current,
    }, { notMerge: true });
  }, [base, animate]);
  useEffect(() => { instance.current?.setOption({ series }, { replaceMerge: ['series'], silent: true }); }, [series]);
  return <div className="chart" ref={element} role="img" aria-label={label} />;
}
export function metricPoints(metric: Metric, run: RunRecord, samples: MetricSample[], moduleId: string, windowMs: number): Point[] {
  const cutoff = windowMs ? (samples.at(-1)?.timestamp_ms ?? 0) - windowMs : -Infinity;
  let first = samples.findIndex(s => s.timestamp_ms >= cutoff);
  if (first < 0) first = samples.length;
  const points: Point[] = [];
  for (let i = first; i < samples.length; i++) {
    points.push([Math.max(0, (samples[i].timestamp_ms - run.started_at_ms) / 1000), value(metric, samples[i], samples[i - 1], moduleId)]);
  }
  return downsampleMinMax(points, MAX_CHART_POINTS);
}
export const MetricChart = memo(function MetricChart({ metric, runs, moduleId, windowMs, reduced, refreshMs }: {
  metric: Metric; runs: ChartRun[]; moduleId: string; windowMs: number; reduced: boolean; refreshMs: number;
}) {
  const meta = metrics[metric];
  const compare = runs.length > 1;
  const series = useMemo(() => runs.map(({ run, samples }, index): Series => ({
    id: `${metric}:${run.id}`, name: compare ? run.id : meta.label, type: 'line', showSymbol: false,
    connectNulls: false, lineStyle: { width: 2 },
    itemStyle: { color: index === 0 ? meta.color : ['#efc880', '#5de4be'][index - 1] },
    areaStyle: compare ? undefined : { opacity: 0.055 },
    data: metricPoints(metric, run, samples, moduleId, windowMs),
  })), [runs, metric, moduleId, windowMs, compare, meta]);
  const base = useMemo((): echarts.EChartsCoreOption => ({
    textStyle: { color: '#9ba9bc', fontFamily: 'system-ui' },
    grid: { left: 60, right: 24, top: compare ? 45 : 25, bottom: 68 },
    tooltip: { trigger: 'axis', confine: true },
    legend: { show: compare, textStyle: { color: '#b5c2d6' } },
    xAxis: { type: 'value', name: 'elapsed s', axisLine: { lineStyle: { color: '#344155' } }, splitLine: { show: false } },
    yAxis: { type: 'value', name: meta.unit, scale: true, splitLine: { lineStyle: { color: '#253040' } } },
    dataZoom: [{ type: 'inside', filterMode: 'none' }, { type: 'slider', height: 18, bottom: 10, borderColor: '#344155', filterMode: 'none' }],
  }), [compare, meta]);
  const points = series.reduce((n, s) => n + (s.data as Point[]).length, 0);
  return <section className="panel chart-panel"><h3>{meta.label}<span>{meta.unit} · {points} pts</span></h3>
    <CanvasChart base={base} series={series} animate={!reduced && refreshMs >= 1000} label={`${meta.label}, ${meta.unit}, aligned elapsed seconds. Use mouse wheel to zoom.`} />
    {runs.every(r => r.samples.length === 0) && <p className="hint">Waiting for retained telemetry.</p>}
    {metric === 'routing' && runs.some(r => r.samples.some(s => s.routing == null)) && <p className="hint">Routing observations are unavailable for older samples without saved instrumentation. Missing values are gaps, not zero failures.</p>}
  </section>;
});
const BINS = 12;
export const BatchChart = memo(function BatchChart({ batches, windowMs, reduced, refreshMs }: { batches: Batch[]; windowMs: number; reduced: boolean; refreshMs: number }) {
  const { values, bins, max } = useMemo(() => {
    const cutoff = windowMs ? (batches.at(-1)?.timestamp_ms ?? 0) - windowMs : 0;
    const values = batches.filter(b => b.timestamp_ms >= cutoff).map(b => b.latency_us / 1000).sort((a, b) => a - b);
    const max = values.at(-1) || 1;
    const bins = Array.from({ length: BINS }, () => 0);
    values.forEach(v => bins[Math.min(BINS - 1, Math.floor(v / max * BINS))]++);
    return { values, bins, max };
  }, [batches, windowMs]);
  const series = useMemo((): Series[] => [{ id: 'bins', type: 'bar', data: bins, itemStyle: { color: '#9eacff', borderRadius: [3, 3, 0, 0] } }], [bins]);
  const base = useMemo((): echarts.EChartsCoreOption => ({
    grid: { left: 42, right: 20, top: 22, bottom: 45 },
    tooltip: { trigger: 'axis', confine: true },
    xAxis: { type: 'category', name: 'ms', data: bins.map((_, i) => `${(i * max / BINS).toFixed(1)}–${((i + 1) * max / BINS).toFixed(1)}`), axisLabel: { color: '#9ba9bc', rotate: 30 } },
    yAxis: { type: 'value', minInterval: 1, axisLabel: { color: '#9ba9bc' }, splitLine: { lineStyle: { color: '#253040' } } },
  }), [bins, max]);
  const percentile = (p: number) => values.length ? values[Math.ceil(values.length * p) - 1].toFixed(2) : '—';
  return <section className="panel chart-panel"><h3>Completed-batch distribution<span>Live only · {values.length} measurements</span></h3>
    <CanvasChart label="Histogram of actual completed batch durations, milliseconds" base={base} series={series} animate={!reduced && refreshMs >= 1000} />
    <p className="hint">p50 {percentile(.5)} · p95 {percentile(.95)} · p99 {percentile(.99)} ms. Latest 2,000 received batches, within selected time window. Not hop/trip latency.</p>
  </section>;
});
