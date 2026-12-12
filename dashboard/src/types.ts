export interface RunConfig {
  module_count: number;
  payload_bytes: number;
  payload_format: 'bytes' | 'json';
  round_trips: number;
  health_check_interval_secs: number;
  max_restarts_per_guest: number;
  message_trace_enabled: boolean;
  exchange_interval_ms: number;
  sample_interval_ms: number;
  traffic_batch_ms?: number;
  auto_stop_minutes: number;
  memory_mib: number;
  max_table_elements: number;
  epoch_interval_ms: number;
  call_timeout_ms: number;
}
export const defaultConfig: RunConfig = {
  module_count: 3, payload_bytes: 256, payload_format: 'bytes', round_trips: 3,
  health_check_interval_secs: 5, max_restarts_per_guest: 3, message_trace_enabled: false,
  exchange_interval_ms: 100, sample_interval_ms: 1000, traffic_batch_ms: 50, auto_stop_minutes: 0,
  memory_mib: 64, max_table_elements: 10000, epoch_interval_ms: 10, call_timeout_ms: 5000,
};
export interface RunRecord {
  id: string; status: string; config: RunConfig; started_at_ms: number;
  stopped_at_ms: number | null; error: string | null;
}
export interface ModuleMetric {
  id: string; state: string; health?: string; restart_count?: number;
  messages_received: number; messages_sent: number; busy_micros: number;
  memory_bytes: number; peak_memory_bytes: number;
}
export interface RoutingTotals {
  accepted: number; delivered: number; failed: number; dropped: number;
}
export interface MetricSample {
  run_id: string; timestamp_ms: number; latest_latency_us: number | null;
  exchanges_total: number; trips_total?: number; exchanges_per_second: number;
  rss_kb: number; cpu_ms: number; cpu_percent: number; threads: number;
  modules: ModuleMetric[];
  latency_window?: {
    count: number; p50_us: number | null; p95_us: number | null; p99_us: number | null;
    min_us: number | null; max_us: number | null; from_ms?: number; to_ms?: number;
  };
  routing?: RoutingTotals | null;
}
export interface Snapshot {
  current_run: RunRecord | null; recent_runs: RunRecord[];
  samples: MetricSample[]; sequence?: number;
}
export interface RoutingObservation {
  message_id: string; from: string; to: string; kind: string; payload_bytes: number;
  timestamp_ms: number; stage: 'accepted' | 'delivered' | 'failed'; error?: string;
}
export interface Batch { run_id: string; latency_us: number; timestamp_ms: number }
export type Envelope =
  | { version: 1; sequence: number; type: 'snapshot'; data: Snapshot }
  | { version: 1; sequence: number; type: 'run'; data: Snapshot }
  | { version: 1; sequence: number; type: 'sample'; data: MetricSample }
  | { version: 1; sequence: number; type: 'traffic'; data: { run_id: string; events: RoutingObservation[]; dropped: number } }
  | { version: 1; sequence: number; type: 'batch'; data: Batch }
  | { version: 1; sequence: number; type: 'gap'; data: { reason: string; dropped: number } };
export interface HistoryResponse {
  run: RunRecord; samples: MetricSample[]; retained_samples: number; limited: boolean;
}
