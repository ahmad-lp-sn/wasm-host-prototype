use std::collections::HashMap;
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{ensure, Context, Result};
use axum::extract::{Path as AxumPath, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use host::router::{Envelope, HOST_ID};
use host::sandbox::{Sandbox, SandboxConfig};
use host::signal;
use host::supervisor::{ModuleSpec, ModuleState, Supervisor};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::sync::{mpsc, Mutex};
use wasmtime::Module;

#[path = "dashboard_support/mod.rs"]
mod dashboard_support;
use dashboard_support::{BatchWindow, StreamHub};
const MAX_SAMPLES: usize = 10_000;
const MAX_RUNS: usize = 100;
const MAX_TELEMETRY_BYTES: u64 = 8 * 1024 * 1024;
const MAX_RETAINED_TELEMETRY_BYTES: usize = 8 * 1024 * 1024;
const MAX_TELEMETRY_RECORD_BYTES: usize = 64 * 1024;
const MODULE_STOP_TIMEOUT: Duration = Duration::from_secs(2);
static RUN_COUNTER: AtomicU64 = AtomicU64::new(1);
static HEALTH_COUNTER: AtomicU64 = AtomicU64::new(1);
const JSON_FIXED_BYTES: usize = 11;
const JSON_DATA_ALPHABET: &[u8] =
    b" !#$%&'()*+,-./0123456789:;<=>?@ABCDEFGHIJKLMNOPQRSTUVWXYZ[]^_`abcdefghijklmnopqrstuvwxyz{|}~";
const MIN_HEALTH_INTERVAL_SECS: u64 = 1;
const MAX_HEALTH_INTERVAL_SECS: u64 = 60;

#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum PayloadFormat {
    #[default]
    Bytes,
    Json,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct RunConfig {
    #[serde(default = "default_module_count")]
    module_count: usize,
    payload_bytes: usize,
    #[serde(default)]
    payload_format: PayloadFormat,
    #[serde(default = "default_round_trips")]
    round_trips: u32,
    #[serde(default = "default_health_check_interval_secs")]
    health_check_interval_secs: u64,
    #[serde(default = "default_max_restarts_per_guest")]
    max_restarts_per_guest: u32,
    #[serde(default)]
    message_trace_enabled: bool,
    exchange_interval_ms: u64,
    sample_interval_ms: u64,
    #[serde(default = "default_traffic_batch_ms")]
    traffic_batch_ms: u64,
    auto_stop_minutes: u64,
    memory_mib: usize,
    max_table_elements: usize,
    epoch_interval_ms: u64,
    call_timeout_ms: u64,
}

impl Default for RunConfig {
    fn default() -> Self {
        Self {
            module_count: signal::DEFAULT_MODULE_COUNT,
            payload_bytes: 256,
            payload_format: PayloadFormat::Bytes,
            round_trips: default_round_trips(),
            health_check_interval_secs: default_health_check_interval_secs(),
            max_restarts_per_guest: default_max_restarts_per_guest(),
            message_trace_enabled: false,
            exchange_interval_ms: 100,
            sample_interval_ms: 1000,
            traffic_batch_ms: default_traffic_batch_ms(),
            auto_stop_minutes: 0,
            memory_mib: 64,
            max_table_elements: 10_000,
            epoch_interval_ms: 10,
            call_timeout_ms: 5000,
        }
    }
}

impl RunConfig {
    fn validate(&self) -> Result<()> {
        ensure!(
            (signal::MIN_MODULE_COUNT..=signal::MAX_MODULE_COUNT).contains(&self.module_count),
            "module_count must be between {} and {}",
            signal::MIN_MODULE_COUNT,
            signal::MAX_MODULE_COUNT
        );
        ensure!(
            (12..=1024).contains(&self.payload_bytes),
            "payload_bytes must be between 12 and 1024"
        );
        ensure!(
            (1..=1000).contains(&self.round_trips),
            "round_trips must be between 1 and 1000"
        );
        ensure!(
            (MIN_HEALTH_INTERVAL_SECS..=MAX_HEALTH_INTERVAL_SECS)
                .contains(&self.health_check_interval_secs),
            "health_check_interval_secs must be between 1 and 60"
        );
        ensure!(
            self.max_restarts_per_guest <= 100,
            "max_restarts_per_guest must be between 0 and 100"
        );
        ensure!(
            (10..=5000).contains(&self.exchange_interval_ms),
            "exchange_interval_ms must be between 10 and 5000"
        );
        validate_sampling(self.sample_interval_ms, self.traffic_batch_ms)?;
        ensure!(
            self.auto_stop_minutes <= 1440,
            "auto_stop_minutes must be between 0 and 1440"
        );
        ensure!(
            (1..=1024).contains(&self.memory_mib),
            "memory_mib must be between 1 and 1024"
        );
        ensure!(
            (1..=100_000).contains(&self.max_table_elements),
            "max_table_elements must be between 1 and 100000"
        );
        ensure!(
            (1..=1000).contains(&self.epoch_interval_ms),
            "epoch_interval_ms must be between 1 and 1000"
        );
        ensure!(
            (10..=60_000).contains(&self.call_timeout_ms),
            "call_timeout_ms must be between 10 and 60000"
        );
        Ok(())
    }
}

fn validate_sampling(sample_interval_ms: u64, traffic_batch_ms: u64) -> Result<()> {
    ensure!(
        (50..=10_000).contains(&sample_interval_ms),
        "sample_interval_ms must be between 50 and 10000"
    );
    ensure!(
        (50..=1000).contains(&traffic_batch_ms),
        "traffic_batch_ms must be between 50 and 1000"
    );
    Ok(())
}

fn default_traffic_batch_ms() -> u64 {
    50
}

fn default_module_count() -> usize {
    signal::DEFAULT_MODULE_COUNT
}

fn default_round_trips() -> u32 {
    3
}

fn default_health_check_interval_secs() -> u64 {
    5
}

fn default_max_restarts_per_guest() -> u32 {
    3
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct RunRecord {
    id: String,
    status: String,
    config: RunConfig,
    started_at_ms: u128,
    stopped_at_ms: Option<u128>,
    error: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct ModuleMetric {
    id: String,
    state: String,
    #[serde(default)]
    health: String,
    #[serde(default)]
    restart_count: u32,
    messages_received: u64,
    messages_sent: u64,
    busy_micros: u64,
    memory_bytes: u64,
    peak_memory_bytes: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct MetricSample {
    run_id: String,
    timestamp_ms: u128,
    latest_latency_us: Option<u128>,
    exchanges_total: u64,
    #[serde(default)]
    trips_total: u64,
    exchanges_per_second: f64,
    rss_kb: u64,
    cpu_ms: u64,
    cpu_percent: f64,
    threads: u64,
    modules: Vec<ModuleMetric>,
    #[serde(default)]
    latency_window: Option<BatchWindow>,
    #[serde(default)]
    routing: Option<host::router::RoutingTotals>,
}

impl MetricSample {
    fn retained_bytes(&self) -> usize {
        std::mem::size_of::<RetainedSample>()
            + self.run_id.capacity()
            + self.modules.capacity() * std::mem::size_of::<ModuleMetric>()
            + self
                .modules
                .iter()
                .map(|module| {
                    module.id.capacity() + module.state.capacity() + module.health.capacity()
                })
                .sum::<usize>()
    }
}

#[derive(Debug)]
struct RetainedSample {
    sample: MetricSample,
    serialized_bytes: usize,
}

#[derive(Debug, Default)]
struct Telemetry {
    samples: VecDeque<RetainedSample>,
    retained_bytes: usize,
    serialized_bytes: usize,
}

impl Telemetry {
    fn push(&mut self, sample: MetricSample, serialized_bytes: usize) -> Result<()> {
        ensure!(
            serialized_bytes <= MAX_TELEMETRY_RECORD_BYTES
                && sample.retained_bytes() <= MAX_RETAINED_TELEMETRY_BYTES,
            "telemetry record exceeds its retention budget"
        );
        self.retained_bytes += sample.retained_bytes();
        self.serialized_bytes += serialized_bytes;
        self.samples.push_back(RetainedSample {
            sample,
            serialized_bytes,
        });
        self.trim(MAX_SAMPLES, MAX_TELEMETRY_BYTES as usize);
        Ok(())
    }

    fn trim(&mut self, max_samples: usize, max_serialized_bytes: usize) {
        while self.samples.len() > max_samples
            || self.serialized_bytes > max_serialized_bytes
            || self.retained_bytes > MAX_RETAINED_TELEMETRY_BYTES
        {
            let Some(oldest) = self.samples.pop_front() else {
                break;
            };
            self.retained_bytes -= oldest.sample.retained_bytes();
            self.serialized_bytes -= oldest.serialized_bytes;
        }
    }
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct JsonPayload {
    data: String,
}

#[derive(Default)]
struct History {
    runs: VecDeque<RunRecord>,
    telemetry: Telemetry,
    telemetry_file_samples: usize,
}

#[derive(Clone)]
struct AppState {
    wasm_dir: PathBuf,
    data_dir: PathBuf,
    current: Arc<Mutex<Option<RunRecord>>>,
    control: Arc<Mutex<Option<mpsc::Sender<RunCommand>>>>,
    sampling: Arc<Mutex<Option<tokio::sync::watch::Sender<SamplingRates>>>>,
    history: Arc<Mutex<History>>,
    stream: Arc<StreamHub>,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
struct SamplingRates {
    sample_interval_ms: u64,
    traffic_batch_ms: u64,
}

enum RunCommand {
    Stop,
    Kill(String),
}

#[derive(Serialize)]
struct RunActionResponse {
    status: String,
    message: String,
}

#[derive(Serialize)]
struct DashboardSnapshot {
    current_run: Option<RunRecord>,
    recent_runs: Vec<RunRecord>,
    samples: Vec<MetricSample>,
    sequence: u64,
}

impl IntoResponse for ApiError {
    fn into_response(self) -> axum::response::Response {
        (self.status, Json(ApiErrorBody { error: self.error })).into_response()
    }
}

#[derive(Serialize)]
struct ApiErrorBody {
    error: String,
}

struct ApiError {
    status: StatusCode,
    error: String,
}

#[tokio::main]
async fn main() -> Result<()> {
    host::set_quiet(true);

    let bind = std::env::var("DASHBOARD_BIND").unwrap_or_else(|_| "127.0.0.1:8080".into());
    let data_dir = std::env::var_os("DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("dashboard-data"));
    let wasm_dir = std::env::var_os("WASM_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(host::default_wasm_dir);

    tokio::fs::create_dir_all(&data_dir)
        .await
        .with_context(|| format!("could not create data directory {}", data_dir.display()))?;
    let mut history = load_history(&data_dir).await?;
    let mut recovered_runs = false;
    for run in &mut history.runs {
        if run.status == "running" || run.status == "stopping" {
            run.status = "interrupted".into();
            run.stopped_at_ms = Some(now_ms());
            run.error = Some("dashboard restarted before the run completed".into());
            recovered_runs = true;
        }
    }
    let state = AppState {
        wasm_dir,
        data_dir,
        current: Arc::new(Mutex::new(None)),
        control: Arc::new(Mutex::new(None)),
        sampling: Arc::new(Mutex::new(None)),
        history: Arc::new(Mutex::new(history)),
        stream: Arc::new(StreamHub::new()),
    };
    if recovered_runs {
        persist_runs(&state.data_dir, &state.history).await?;
    }

    let asset_dir = std::env::var_os("DASHBOARD_ASSET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("dashboard/dist"));
    ensure!(
        asset_dir.join("index.html").is_file(),
        "dashboard assets missing at {}; run `cd dashboard && npm ci && npm run build` or set DASHBOARD_ASSET_DIR",
        asset_dir.display()
    );
    let app = Router::new()
        .route("/api/state", get(get_state))
        .route("/api/ws", get(dashboard_support::websocket))
        .route(
            "/api/runs/{run_id}/samples",
            get(dashboard_support::run_samples),
        )
        .route(
            "/api/runs/{run_id}/export",
            get(dashboard_support::export_run),
        )
        .route("/api/start", post(start_run))
        .route("/api/stop", post(stop_run))
        .route("/api/sampling", post(update_sampling))
        .route("/api/guests/{module_id}/kill", post(kill_guest))
        .fallback_service(tower_http::services::ServeDir::new(asset_dir))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&bind)
        .await
        .with_context(|| format!("could not bind dashboard to {bind}"))?;
    println!("Wasm experiment dashboard listening on http://{bind}");
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .context("dashboard HTTP server failed")?;
    Ok(())
}

async fn get_state(State(state): State<AppState>) -> Json<DashboardSnapshot> {
    Json(dashboard_support::snapshot(&state).await)
}

async fn snapshot_data(state: &AppState, sequence: u64) -> DashboardSnapshot {
    let current_run = state.current.lock().await.clone();
    let history = state.history.lock().await;
    let displayed_run_id = current_run
        .as_ref()
        .map(|run| run.id.as_str())
        .or_else(|| history.runs.back().map(|run| run.id.as_str()));
    let samples = displayed_run_id
        .map(|run_id| {
            let samples: Vec<_> = history
                .telemetry
                .samples
                .iter()
                .map(|entry| &entry.sample)
                .filter(|sample| sample.run_id == run_id)
                .collect();
            let start = samples.len().saturating_sub(2000);
            samples.into_iter().skip(start).cloned().collect()
        })
        .unwrap_or_default();
    DashboardSnapshot {
        current_run,
        recent_runs: history.runs.iter().rev().cloned().collect(),
        samples,
        sequence,
    }
}

async fn start_run(
    State(state): State<AppState>,
    Json(config): Json<RunConfig>,
) -> Result<Json<RunRecord>, ApiError> {
    config.validate().map_err(|error| ApiError {
        status: StatusCode::BAD_REQUEST,
        error: format!("{error:#}"),
    })?;

    let mut current = state.current.lock().await;
    if current
        .as_ref()
        .is_some_and(|run| run.status == "running" || run.status == "stopping")
    {
        return Err(ApiError {
            status: StatusCode::CONFLICT,
            error: "a run is already active".into(),
        });
    }

    let started_at_ms = now_ms();
    let record = RunRecord {
        id: format!(
            "run-{started_at_ms}-{}",
            RUN_COUNTER.fetch_add(1, Ordering::Relaxed)
        ),
        status: "running".into(),
        config,
        started_at_ms,
        stopped_at_ms: None,
        error: None,
    };
    push_run(&state.history, record.clone()).await;
    if let Err(error) = persist_runs(&state.data_dir, &state.history).await {
        remove_run(&state.history, &record.id).await;
        return Err(internal_api_error(error));
    }

    let (control_tx, control_rx) = mpsc::channel(16);
    *state.control.lock().await = Some(control_tx);
    *current = Some(record.clone());
    drop(current);
    dashboard_support::publish_run(&state)
        .await
        .map_err(internal_api_error)?;

    let response_record = record.clone();
    let worker_state = state.clone();
    tokio::spawn(async move {
        let outcome = run_workload(worker_state.clone(), record.clone(), control_rx).await;
        let mut finished = record;
        finished.stopped_at_ms = Some(now_ms());
        match outcome {
            Ok(StopReason::Requested) => finished.status = "stopped".into(),
            Ok(StopReason::Duration) => finished.status = "completed".into(),
            Err(error) => {
                finished.status = "failed".into();
                finished.error = Some(format!("{error:#}"));
                eprintln!("[DASHBOARD] run {} failed: {error:#}", finished.id);
            }
        }
        {
            let mut control = worker_state.control.lock().await;
            control.take();
        }
        worker_state.sampling.lock().await.take();
        let mut current = worker_state.current.lock().await;
        if let Some(latest) = current.as_ref().filter(|run| run.id == finished.id) {
            finished.config = latest.config.clone();
        }
        *current = Some(finished.clone());
        update_run(&worker_state.history, finished).await;
        if let Err(error) = persist_runs(&worker_state.data_dir, &worker_state.history).await {
            eprintln!("[DASHBOARD] could not persist run history: {error:#}");
        }
        drop(current);
        if let Err(error) = dashboard_support::publish_run(&worker_state).await {
            eprintln!("[DASHBOARD] could not publish final run state: {error:#}");
        }
    });

    Ok(Json(response_record))
}

async fn stop_run(State(state): State<AppState>) -> Result<Json<RunRecord>, ApiError> {
    let mut current = state.current.lock().await;
    let Some(mut run) = current.clone() else {
        return Err(ApiError {
            status: StatusCode::CONFLICT,
            error: "there is no active run".into(),
        });
    };
    if run.status != "running" {
        return Err(ApiError {
            status: StatusCode::CONFLICT,
            error: "there is no active run".into(),
        });
    }

    let Some(control) = state.control.lock().await.as_ref().cloned() else {
        return Err(ApiError {
            status: StatusCode::CONFLICT,
            error: "the active run is not accepting a stop request".into(),
        });
    };
    control.send(RunCommand::Stop).await.map_err(|_| ApiError {
        status: StatusCode::CONFLICT,
        error: "the active run has already stopped".into(),
    })?;
    run.status = "stopping".into();
    *current = Some(run.clone());
    update_run(&state.history, run.clone()).await;
    persist_runs(&state.data_dir, &state.history)
        .await
        .map_err(internal_api_error)?;
    drop(current);
    dashboard_support::publish_run(&state)
        .await
        .map_err(internal_api_error)?;
    Ok(Json(run))
}

async fn update_sampling(
    State(state): State<AppState>,
    Json(rates): Json<SamplingRates>,
) -> Result<Json<RunRecord>, ApiError> {
    validate_sampling(rates.sample_interval_ms, rates.traffic_batch_ms).map_err(|error| {
        ApiError {
            status: StatusCode::BAD_REQUEST,
            error: format!("{error:#}"),
        }
    })?;
    let mut current = state.current.lock().await;
    let Some(mut run) = current.clone().filter(|run| run.status == "running") else {
        return Err(ApiError {
            status: StatusCode::CONFLICT,
            error: "there is no active run".into(),
        });
    };
    let sent = state
        .sampling
        .lock()
        .await
        .as_ref()
        .is_some_and(|sender| sender.send(rates).is_ok());
    if !sent {
        return Err(ApiError {
            status: StatusCode::CONFLICT,
            error: "the active run is not accepting sampling changes".into(),
        });
    }
    run.config.sample_interval_ms = rates.sample_interval_ms;
    run.config.traffic_batch_ms = rates.traffic_batch_ms;
    *current = Some(run.clone());
    update_run(&state.history, run.clone()).await;
    persist_runs(&state.data_dir, &state.history)
        .await
        .map_err(internal_api_error)?;
    drop(current);
    dashboard_support::publish_run(&state)
        .await
        .map_err(internal_api_error)?;
    Ok(Json(run))
}

async fn kill_guest(
    State(state): State<AppState>,
    AxumPath(module_id): AxumPath<String>,
) -> Result<Json<RunActionResponse>, ApiError> {
    let active_run = state.current.lock().await.clone();
    let Some(run) = active_run.filter(|run| run.status == "running") else {
        return Err(ApiError {
            status: StatusCode::CONFLICT,
            error: "there is no active run".into(),
        });
    };
    let valid_module = signal::module_ids(run.config.module_count)
        .is_ok_and(|ids| ids.iter().any(|id| id == &module_id));
    if !valid_module {
        return Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            error: "module_id is not part of the active signal ring".into(),
        });
    }
    let Some(control) = state.control.lock().await.as_ref().cloned() else {
        return Err(ApiError {
            status: StatusCode::CONFLICT,
            error: "the active run is not accepting guest actions".into(),
        });
    };
    control
        .send(RunCommand::Kill(module_id.clone()))
        .await
        .map_err(|_| ApiError {
            status: StatusCode::CONFLICT,
            error: "the active run has already stopped".into(),
        })?;
    Ok(Json(RunActionResponse {
        status: "accepted".into(),
        message: format!("kill requested for {module_id}; recovery policy will be applied"),
    }))
}

#[derive(Clone, Copy)]
enum StopReason {
    Requested,
    Duration,
}

struct GuestRecovery<'a> {
    supervisor: &'a Supervisor,
    module_ids: &'a [String],
    module: &'a Module,
    wasm_bytes: u64,
    timeout: Duration,
    max_restarts: u32,
}

async fn check_guest_health(
    recovery: &GuestRecovery<'_>,
    restart_counts: &mut HashMap<String, u32>,
    health_states: &mut HashMap<String, &'static str>,
) -> Result<bool> {
    let mut recovered = false;
    for module_id in recovery.module_ids {
        let is_running = recovery
            .supervisor
            .list_modules()
            .into_iter()
            .find(|module| module.id == *module_id)
            .is_some_and(|module| module.state == ModuleState::Running);
        let probe = if is_running {
            probe_guest(recovery.supervisor, module_id, recovery.timeout).await
        } else {
            Err(anyhow::anyhow!("module is not running"))
        };
        match probe {
            Ok(()) => {
                health_states.insert(module_id.clone(), "healthy");
            }
            Err(error) => {
                eprintln!("[HEALTH] {module_id} is unhealthy: {error:#}");
                health_states.insert(module_id.clone(), "unhealthy");
                restart_guest(recovery, module_id, restart_counts, health_states).await?;
                recovered = true;
            }
        }
    }
    Ok(recovered)
}

async fn probe_guest(supervisor: &Supervisor, module_id: &str, timeout: Duration) -> Result<()> {
    let nonce = HEALTH_COUNTER.fetch_add(1, Ordering::Relaxed).to_le_bytes();
    supervisor
        .send_to_module(
            module_id,
            Envelope::new(HOST_ID, module_id, "health_check", nonce.to_vec()),
        )
        .await
        .with_context(|| format!("could not send health check to {module_id}"))?;
    wait_for_guest_message(supervisor, module_id, "health_ok", Some(&nonce), timeout).await?;
    Ok(())
}

async fn wait_for_guest_message(
    supervisor: &Supervisor,
    module_id: &str,
    kind: &str,
    expected_payload: Option<&[u8]>,
    timeout: Duration,
) -> Result<Envelope> {
    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        ensure!(
            !remaining.is_zero(),
            "timed out waiting for {kind} from {module_id}"
        );
        if let Some(message) = supervisor
            .recv_host(remaining.min(Duration::from_millis(100)))
            .await
        {
            if message.from == module_id && message.kind == kind {
                if let Some(payload) = expected_payload {
                    ensure!(
                        message.payload == payload,
                        "{kind} from {module_id} carried an unexpected payload"
                    );
                }
                return Ok(message);
            }
            eprintln!(
                "[HEALTH] ignoring unexpected host message {} from {} while waiting for {kind} from {module_id}",
                message.kind, message.from
            );
        }

        let is_running = supervisor
            .list_modules()
            .into_iter()
            .find(|module| module.id == module_id)
            .is_some_and(|module| module.state == ModuleState::Running);
        ensure!(is_running, "module {module_id} stopped responding");
    }
}

async fn restart_guest(
    recovery: &GuestRecovery<'_>,
    module_id: &str,
    restart_counts: &mut HashMap<String, u32>,
    health_states: &mut HashMap<String, &'static str>,
) -> Result<()> {
    loop {
        let module_state = recovery
            .supervisor
            .list_modules()
            .into_iter()
            .find(|module| module.id == module_id)
            .map(|module| module.state);
        if module_state == Some(ModuleState::Running) {
            recovery
                .supervisor
                .kill_module(module_id)
                .await
                .with_context(|| format!("could not stop unhealthy guest {module_id}"))?;
        }

        let attempts = restart_counts.entry(module_id.to_string()).or_default();
        ensure!(
            *attempts < recovery.max_restarts,
            "guest {module_id} exhausted its restart budget ({})",
            recovery.max_restarts
        );
        *attempts += 1;
        let attempt = *attempts;
        health_states.insert(module_id.to_string(), "recovering");

        let backoff_ms = 100u64.saturating_mul(1u64 << attempt.saturating_sub(1).min(4));
        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
        match recovery
            .supervisor
            .spawn_module(ModuleSpec::from_compiled(
                module_id,
                recovery.module.clone(),
                recovery.wasm_bytes,
            ))
            .await
        {
            Ok(_) => {
                let ready = async {
                    signal::configure_ring(
                        recovery.supervisor,
                        recovery.module_ids,
                        recovery.timeout,
                    )
                    .await?;
                    probe_guest(recovery.supervisor, module_id, recovery.timeout).await
                }
                .await;
                match ready {
                    Ok(()) => {
                        health_states.insert(module_id.to_string(), "healthy");
                        eprintln!(
                            "[HEALTH] restarted {module_id} successfully (attempt {attempt})"
                        );
                        return Ok(());
                    }
                    Err(error) => {
                        eprintln!(
                            "[HEALTH] restarted {module_id} did not become healthy (attempt {attempt}): {error:#}"
                        );
                        health_states.insert(module_id.to_string(), "unhealthy");
                    }
                }
            }
            Err(error) => {
                eprintln!("[HEALTH] failed to spawn {module_id} (attempt {attempt}): {error:#}");
                health_states.insert(module_id.to_string(), "unhealthy");
            }
        }
    }
}

async fn run_workload(
    state: AppState,
    run: RunRecord,
    mut commands: mpsc::Receiver<RunCommand>,
) -> Result<StopReason> {
    let config = &run.config;
    let sandbox_config = SandboxConfig {
        max_memory_bytes: config.memory_mib * 1024 * 1024,
        max_table_elements: config.max_table_elements,
        epoch_interval: Duration::from_millis(config.epoch_interval_ms),
        call_timeout: Duration::from_millis(config.call_timeout_ms),
        ..SandboxConfig::default()
    };
    let sandbox = Sandbox::new(sandbox_config)?;
    let path = state.wasm_dir.join("guest_signal.wasm");
    let wasm = tokio::fs::read(&path)
        .await
        .with_context(|| format!("could not read signal guest {}", path.display()))?;
    let wasm_bytes = wasm.len() as u64;
    let module = sandbox
        .compile(&wasm)
        .map_err(|error| anyhow::anyhow!("could not compile signal guest: {error:#}"))?;
    drop(wasm);
    let supervisor = Arc::new(Supervisor::new(sandbox));
    supervisor.set_trace_enabled(config.message_trace_enabled);
    let module_ids = signal::module_ids(config.module_count)?;
    for module_id in &module_ids {
        supervisor
            .spawn_module(ModuleSpec::from_compiled(
                module_id,
                module.clone(),
                wasm_bytes,
            ))
            .await?;
    }
    signal::configure_ring(
        &supervisor,
        &module_ids,
        Duration::from_millis(config.call_timeout_ms),
    )
    .await?;

    let payload = match config.payload_format {
        PayloadFormat::Bytes => vec![b'a'; config.payload_bytes],
        PayloadFormat::Json => serde_json::to_vec(&json_payload(config.payload_bytes)?)?,
    };
    let mut restart_counts = module_ids
        .iter()
        .map(|module_id| (module_id.clone(), 0))
        .collect::<HashMap<_, _>>();
    let mut health_states = module_ids
        .iter()
        .map(|module_id| (module_id.clone(), "healthy"))
        .collect::<HashMap<_, _>>();
    let recovery = GuestRecovery {
        supervisor: &supervisor,
        module_ids: &module_ids,
        module: &module,
        wasm_bytes,
        timeout: Duration::from_millis(config.call_timeout_ms),
        max_restarts: config.max_restarts_per_guest,
    };
    check_guest_health(&recovery, &mut restart_counts, &mut health_states).await?;
    let work = Arc::new(Mutex::new(dashboard_support::WorkMetrics {
        health: health_states.clone(),
        restarts: restart_counts.clone(),
        ..Default::default()
    }));
    let mut collector =
        dashboard_support::collect(state.clone(), run.clone(), supervisor.clone(), work.clone())
            .await;
    let mut exchange_timer =
        tokio::time::interval(Duration::from_millis(config.exchange_interval_ms));
    exchange_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut health_timer =
        tokio::time::interval(Duration::from_secs(config.health_check_interval_secs));
    health_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    health_timer.tick().await;
    let started = Instant::now();
    let auto_stop = (config.auto_stop_minutes > 0)
        .then(|| started + Duration::from_secs(config.auto_stop_minutes * 60));
    let stop_reason = async { 'run: loop {
        tokio::select! {
            result = collector.wait_failure() => {
                break 'run result.and_then(|()| Err(anyhow::anyhow!("telemetry collector stopped unexpectedly")));
            }
            command = commands.recv() => {
                match command {
                    Some(RunCommand::Stop) => break 'run Ok(StopReason::Requested),
                    Some(RunCommand::Kill(module_id)) => {
                        health_states.insert(module_id.clone(), "recovering");
                        dashboard_support::update_recovery(&work, &health_states, &restart_counts).await;
                        restart_guest(
                            &recovery,
                            &module_id,
                            &mut restart_counts,
                            &mut health_states,
                        ).await?;
                        dashboard_support::update_recovery(&work, &health_states, &restart_counts).await;
                    }
                    None => break 'run Err(anyhow::anyhow!("run control channel closed")),
                }
            }
            _ = async {
                if let Some(deadline) = auto_stop {
                    tokio::time::sleep_until(deadline.into()).await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => break 'run Ok(StopReason::Duration),
            _ = exchange_timer.tick() => {
                let exchange_future = async {
                    signal::exchange(
                        &supervisor,
                        &module_ids,
                        config.round_trips,
                        &payload,
                        Duration::from_millis(config.call_timeout_ms),
                    )
                    .await
                    .map_err(anyhow::Error::from)
                };
                tokio::pin!(exchange_future);
                let mut pending_kill = None;
                let mut stop_after_exchange = false;
                let result = loop {
                    tokio::select! {
                        biased;
                        command = commands.recv(), if !stop_after_exchange && pending_kill.is_none() => {
                            match command {
                                Some(RunCommand::Stop) => stop_after_exchange = true,
                                Some(RunCommand::Kill(module_id)) => pending_kill = Some(module_id),
                                None => break Err(anyhow::anyhow!("run control channel closed")),
                            }
                        }
                        result = &mut exchange_future => break result,
                    }
                };
                if let Ok(latency) = &result {
                    let mut metrics = work.lock().await;
                    metrics.latest_latency_us = Some(latency.as_micros());
                    metrics.exchanges_total += 1;
                    metrics.trips_total +=
                        (module_ids.len() as u64).saturating_mul(config.round_trips as u64);
                    if metrics.latencies.len() == 2048 {
                        metrics.latencies.pop_front();
                    }
                    metrics.latencies.push_back(latency.as_micros());
                    drop(metrics);
                    state.stream.publish("batch", serde_json::json!({
                        "run_id":run.id, "latency_us":latency.as_micros(), "timestamp_ms":now_ms()
                    })).await?;
                }
                if stop_after_exchange {
                    break 'run Ok(StopReason::Requested);
                }
                if let Some(module_id) = pending_kill {
                    health_states.insert(module_id.clone(), "recovering");
                    dashboard_support::update_recovery(&work, &health_states, &restart_counts).await;
                    restart_guest(
                        &recovery,
                        &module_id,
                        &mut restart_counts,
                        &mut health_states,
                    ).await?;
                    dashboard_support::update_recovery(&work, &health_states, &restart_counts).await;
                }
                match result {
                    Ok(_) => {}
                    Err(error) => {
                        eprintln!("[DASHBOARD] exchange failed; probing guests: {error:#}");
                        let recovered = check_guest_health(
                            &recovery,
                            &mut restart_counts,
                            &mut health_states,
                        ).await?;
                        dashboard_support::update_recovery(&work, &health_states, &restart_counts).await;
                        if !recovered {
                            break 'run Err(error);
                        }
                    }
                }
            }
            _ = health_timer.tick() => {
                check_guest_health(
                    &recovery,
                    &mut restart_counts,
                    &mut health_states,
                ).await?;
                dashboard_support::update_recovery(&work, &health_states, &restart_counts).await;
            }
        }
    }}.await;

    for module in supervisor.list_modules() {
        if module.state == ModuleState::Running {
            if let Err(stop_error) = supervisor
                .stop_module(&module.id, MODULE_STOP_TIMEOUT)
                .await
            {
                eprintln!(
                    "[DASHBOARD] graceful stop timed out for {}; force-killing module: {stop_error:#}",
                    module.id
                );
                supervisor
                    .kill_module(&module.id)
                    .await
                    .with_context(|| format!("could not force-stop module {}", module.id))?;
            }
        }
    }
    supervisor.shutdown().await;
    dashboard_support::update_recovery(&work, &health_states, &restart_counts).await;
    collector.finish().await?;
    let stop_reason = stop_reason?;
    Ok(stop_reason)
}

fn module_metrics(
    supervisor: &Supervisor,
    health_states: &HashMap<String, &'static str>,
    restart_counts: &HashMap<String, u32>,
) -> Vec<ModuleMetric> {
    supervisor
        .list_modules()
        .into_iter()
        .map(|module| ModuleMetric {
            id: module.id.clone(),
            state: format!("{:?}", module.state),
            health: health_states
                .get(module.id.as_str())
                .copied()
                .unwrap_or("unknown")
                .to_string(),
            restart_count: restart_counts.get(module.id.as_str()).copied().unwrap_or(0),
            messages_received: module.messages_received,
            messages_sent: module.messages_sent,
            busy_micros: module.busy_micros,
            memory_bytes: module.memory_bytes,
            peak_memory_bytes: module.peak_memory_bytes,
        })
        .collect()
}

fn json_payload(size: usize) -> Result<JsonPayload> {
    ensure!(
        (JSON_FIXED_BYTES + 1..=1024).contains(&size),
        "JSON payload size must be between 12 and 1024 bytes"
    );
    let mut state = 0x9e37_79b9_7f4a_7c15_u64 ^ size as u64;
    let data = (0..size - JSON_FIXED_BYTES)
        .map(|_| {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            let value = state.wrapping_mul(0x2545_f491_4f6c_dd1d);
            JSON_DATA_ALPHABET[(value % JSON_DATA_ALPHABET.len() as u64) as usize] as char
        })
        .collect();
    let object = JsonPayload { data };
    let serialized = serde_json::to_vec(&object).context("could not serialize JSON payload")?;
    ensure!(
        serialized.len() == size,
        "expected JSON payload of {size} bytes, got {}",
        serialized.len()
    );
    Ok(object)
}

async fn record_sample(
    data_dir: &Path,
    history: &Arc<Mutex<History>>,
    sample: MetricSample,
) -> Result<()> {
    let mut line = serde_json::to_vec(&sample)?;
    line.push(b'\n');
    ensure!(
        line.len() <= MAX_TELEMETRY_RECORD_BYTES
            && sample.retained_bytes() <= MAX_RETAINED_TELEMETRY_BYTES,
        "telemetry record exceeds its retention budget"
    );
    let path = data_dir.join("telemetry.jsonl");
    let mut file = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .await
        .with_context(|| format!("could not open telemetry file {}", path.display()))?;
    file.write_all(&line).await?;
    file.flush().await?;
    drop(file);
    let file_samples = {
        let mut history = history.lock().await;
        history.telemetry.push(sample, line.len())?;
        history.telemetry_file_samples += 1;
        history.telemetry_file_samples
    };
    if file_samples > MAX_SAMPLES || tokio::fs::metadata(&path).await?.len() > MAX_TELEMETRY_BYTES {
        let compacted = compact_telemetry(&path).await?;
        history.lock().await.telemetry_file_samples = compacted.samples.len();
    }
    Ok(())
}

async fn read_recent_telemetry(path: &Path) -> Result<(Telemetry, usize, bool)> {
    let file = tokio::fs::File::open(path)
        .await
        .with_context(|| format!("could not open telemetry file {}", path.display()))?;
    let mut reader = BufReader::new(file);
    let mut line = Vec::new();
    let mut telemetry = Telemetry::default();
    let mut records = 0;
    loop {
        line.clear();
        loop {
            let buffer = reader.fill_buf().await?;
            if buffer.is_empty() {
                let incomplete = !line.is_empty();
                if incomplete {
                    eprintln!(
                        "[DASHBOARD] ignoring an incomplete final telemetry record in {}",
                        path.display()
                    );
                }
                return Ok((telemetry, records, incomplete));
            }
            let newline = buffer.iter().position(|byte| *byte == b'\n');
            let len = newline.map_or(buffer.len(), |index| index + 1);
            ensure!(
                line.len() + len <= MAX_TELEMETRY_RECORD_BYTES,
                "telemetry record exceeds {} bytes in {}",
                MAX_TELEMETRY_RECORD_BYTES,
                path.display()
            );
            line.extend_from_slice(&buffer[..len]);
            reader.consume(len);
            if newline.is_some() {
                break;
            }
        }
        let sample: MetricSample = serde_json::from_slice(&line)
            .with_context(|| format!("invalid telemetry record in {}", path.display()))?;
        // Re-encoding accounts for defaulted fields in older saved samples.
        let serialized_bytes = serde_json::to_vec(&sample)?.len() + 1;
        telemetry.push(sample, serialized_bytes)?;
        records += 1;
    }
}

async fn write_telemetry(path: &Path, telemetry: &Telemetry) -> Result<()> {
    let temporary = path.with_extension("jsonl.tmp");
    let file = tokio::fs::File::create(&temporary)
        .await
        .with_context(|| format!("could not create telemetry file {}", temporary.display()))?;
    let mut writer = BufWriter::new(file);
    for entry in &telemetry.samples {
        let mut line = serde_json::to_vec(&entry.sample)?;
        line.push(b'\n');
        writer.write_all(&line).await?;
    }
    writer.flush().await?;
    drop(writer);
    tokio::fs::rename(temporary, path).await?;
    Ok(())
}

async fn compact_telemetry(path: &Path) -> Result<Telemetry> {
    let (mut telemetry, _, _) = read_recent_telemetry(path).await?;
    // Leave headroom so the next sample does not trigger another compaction.
    telemetry.trim(MAX_SAMPLES / 2, MAX_TELEMETRY_BYTES as usize / 2);
    write_telemetry(path, &telemetry).await?;
    Ok(telemetry)
}

async fn push_run(history: &Arc<Mutex<History>>, run: RunRecord) {
    let mut history = history.lock().await;
    history.runs.push_back(run);
    while history.runs.len() > MAX_RUNS {
        history.runs.pop_front();
    }
}

async fn update_run(history: &Arc<Mutex<History>>, run: RunRecord) {
    let mut history = history.lock().await;
    if let Some(existing) = history.runs.iter_mut().find(|item| item.id == run.id) {
        *existing = run;
    }
}

async fn remove_run(history: &Arc<Mutex<History>>, run_id: &str) {
    history.lock().await.runs.retain(|run| run.id != run_id);
}

async fn persist_runs(data_dir: &Path, history: &Arc<Mutex<History>>) -> Result<()> {
    let history = history.lock().await;
    let runs = history.runs.iter().cloned().collect::<Vec<_>>();
    let path = data_dir.join("runs.json");
    let temporary = data_dir.join("runs.json.tmp");
    tokio::fs::write(&temporary, serde_json::to_vec_pretty(&runs)?).await?;
    tokio::fs::rename(temporary, path).await?;
    Ok(())
}

async fn load_history(data_dir: &Path) -> Result<History> {
    let mut history = History::default();
    let runs_path = data_dir.join("runs.json");
    if tokio::fs::try_exists(&runs_path).await? {
        let bytes = tokio::fs::read(&runs_path).await?;
        let runs: Vec<RunRecord> = serde_json::from_slice(&bytes)
            .with_context(|| format!("invalid run history in {}", runs_path.display()))?;
        history
            .runs
            .extend(runs.into_iter().rev().take(MAX_RUNS).rev());
    }

    let telemetry_path = data_dir.join("telemetry.jsonl");
    if tokio::fs::try_exists(&telemetry_path).await? {
        let (mut telemetry, records, incomplete) = read_recent_telemetry(&telemetry_path).await?;
        let oversized = records > MAX_SAMPLES
            || tokio::fs::metadata(&telemetry_path).await?.len() > MAX_TELEMETRY_BYTES;
        if oversized {
            telemetry.trim(MAX_SAMPLES / 2, MAX_TELEMETRY_BYTES as usize / 2);
        }
        if oversized || incomplete {
            write_telemetry(&telemetry_path, &telemetry).await?;
            history.telemetry_file_samples = telemetry.samples.len();
        } else {
            history.telemetry_file_samples = records;
        }
        history.telemetry = telemetry;
    }
    Ok(history)
}

fn internal_api_error(error: anyhow::Error) -> ApiError {
    eprintln!("[DASHBOARD] API operation failed: {error:#}");
    ApiError {
        status: StatusCode::INTERNAL_SERVER_ERROR,
        error: format!("{error:#}"),
    }
}

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
}

fn process_stats() -> (u64, u64, u64) {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let field = |name: &str| {
        status
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .and_then(|value| value.split_whitespace().next())
            .and_then(|value| value.parse().ok())
            .unwrap_or(0)
    };
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let cpu_ms = stat
        .rsplit_once(')')
        .map(|(_, rest)| {
            let fields: Vec<&str> = rest.split_whitespace().collect();
            let ticks = |index: usize| {
                fields
                    .get(index)
                    .and_then(|value| value.parse::<u64>().ok())
                    .unwrap_or(0)
            };
            (ticks(11) + ticks(12)) * 10
        })
        .unwrap_or(0);
    (field("VmRSS:"), cpu_ms, field("Threads:"))
}

#[cfg(test)]
mod tests {
    use super::*;

    pub(super) struct TestData(pub(super) PathBuf);

    impl TestData {
        pub(super) async fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "wasm-dashboard-telemetry-{}-{}",
                std::process::id(),
                RUN_COUNTER.fetch_add(1, Ordering::Relaxed)
            ));
            tokio::fs::create_dir(&path).await.unwrap();
            Self(path)
        }
    }

    impl Drop for TestData {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.0).expect("clean up test-owned telemetry directory");
        }
    }

    pub(super) fn telemetry_sample(timestamp_ms: u128, module_count: usize) -> MetricSample {
        MetricSample {
            run_id: "previous-run".into(),
            timestamp_ms,
            latest_latency_us: Some(1234),
            exchanges_total: 10_000,
            trips_total: 90_000,
            exchanges_per_second: 10.0,
            rss_kb: 40_000,
            cpu_ms: 1000,
            cpu_percent: 1.0,
            threads: 8,
            latency_window: None,
            routing: None,
            modules: (1..=module_count)
                .map(|index| ModuleMetric {
                    id: format!("signal-{index}"),
                    state: "Running".into(),
                    health: "healthy".into(),
                    restart_count: 0,
                    messages_received: 100_000,
                    messages_sent: 100_000,
                    busy_micros: 100_000,
                    memory_bytes: 1_179_648,
                    peak_memory_bytes: 1_179_648,
                })
                .collect(),
        }
    }

    async fn seed_telemetry(path: &Path, count: usize, modules: usize) {
        let mut file = BufWriter::new(tokio::fs::File::create(path).await.unwrap());
        for index in 0..count {
            let mut line = serde_json::to_vec(&telemetry_sample(index as u128, modules)).unwrap();
            line.push(b'\n');
            file.write_all(&line).await.unwrap();
        }
        file.flush().await.unwrap();
    }

    #[test]
    fn telemetry_evicts_oldest_at_count_serialized_and_retained_limits() {
        let mut telemetry = Telemetry::default();
        for index in 0..=MAX_SAMPLES {
            let sample = telemetry_sample(index as u128, 0);
            let bytes = serde_json::to_vec(&sample).unwrap().len() + 1;
            telemetry.push(sample, bytes).unwrap();
        }
        assert_eq!(telemetry.samples.len(), MAX_SAMPLES);
        assert_eq!(telemetry.samples.front().unwrap().sample.timestamp_ms, 1);
        assert_eq!(
            telemetry.samples.back().unwrap().sample.timestamp_ms,
            MAX_SAMPLES as u128
        );

        let mut telemetry = Telemetry::default();
        for index in 0..MAX_SAMPLES {
            let sample = telemetry_sample(index as u128, 16);
            let bytes = serde_json::to_vec(&sample).unwrap().len() + 1;
            telemetry.push(sample, bytes).unwrap();
        }
        assert!(telemetry.samples.front().unwrap().sample.timestamp_ms > 0);
        assert!(telemetry.serialized_bytes <= MAX_TELEMETRY_BYTES as usize);
        assert!(telemetry.retained_bytes <= MAX_RETAINED_TELEMETRY_BYTES);
        assert_eq!(
            telemetry.samples.back().unwrap().sample.timestamp_ms,
            MAX_SAMPLES as u128 - 1
        );

        let mut telemetry = Telemetry::default();
        for index in 0..3 {
            let mut sample = telemetry_sample(index, 0);
            sample
                .run_id
                .reserve_exact(MAX_RETAINED_TELEMETRY_BYTES / 2);
            let bytes = serde_json::to_vec(&sample).unwrap().len() + 1;
            telemetry.push(sample, bytes).unwrap();
        }
        assert!(telemetry.retained_bytes <= MAX_RETAINED_TELEMETRY_BYTES);
        assert_eq!(telemetry.samples.len(), 1);
        assert_eq!(telemetry.samples.back().unwrap().sample.timestamp_ms, 2);
    }

    #[tokio::test]
    async fn oversized_history_is_bounded_and_compaction_leaves_append_headroom() {
        let data = TestData::new().await;
        let path = data.0.join("telemetry.jsonl");
        seed_telemetry(&path, MAX_SAMPLES, 16).await;
        assert!(tokio::fs::metadata(&path).await.unwrap().len() > MAX_TELEMETRY_BYTES);
        let run = RunRecord {
            id: "previous-run".into(),
            status: "stopped".into(),
            config: RunConfig::default(),
            started_at_ms: 0,
            stopped_at_ms: Some(1),
            error: None,
        };
        let runs = serde_json::to_vec(&vec![run]).unwrap();
        tokio::fs::write(data.0.join("runs.json"), &runs)
            .await
            .unwrap();

        let history = load_history(&data.0).await.unwrap();
        assert_eq!(history.runs[0].id, "previous-run");
        assert!(history.telemetry.samples.len() <= MAX_SAMPLES / 2);
        assert!(history.telemetry.retained_bytes <= MAX_RETAINED_TELEMETRY_BYTES);
        assert_eq!(
            history
                .telemetry
                .samples
                .back()
                .unwrap()
                .sample
                .timestamp_ms,
            MAX_SAMPLES as u128 - 1
        );
        let compacted_bytes = tokio::fs::metadata(&path).await.unwrap().len();
        assert!(compacted_bytes <= MAX_TELEMETRY_BYTES / 2);
        assert_eq!(
            tokio::fs::read(data.0.join("runs.json")).await.unwrap(),
            runs
        );

        let history = Arc::new(Mutex::new(history));
        let mut added_bytes = 0;
        for index in MAX_SAMPLES..MAX_SAMPLES + 20 {
            let sample = telemetry_sample(index as u128, 3);
            added_bytes += serde_json::to_vec(&sample).unwrap().len() as u64 + 1;
            record_sample(&data.0, &history, sample).await.unwrap();
        }
        assert_eq!(
            tokio::fs::metadata(&path).await.unwrap().len(),
            compacted_bytes + added_bytes
        );
        let (saved, records, incomplete) = read_recent_telemetry(&path).await.unwrap();
        assert!(!incomplete);
        assert_eq!(records, history.lock().await.telemetry_file_samples);
        assert_eq!(
            saved.samples.back().unwrap().sample.timestamp_ms,
            MAX_SAMPLES as u128 + 19
        );
    }

    #[tokio::test]
    async fn recording_over_the_file_count_limit_compacts_small_records() {
        let data = TestData::new().await;
        let path = data.0.join("telemetry.jsonl");
        seed_telemetry(&path, MAX_SAMPLES, 0).await;
        assert!(tokio::fs::metadata(&path).await.unwrap().len() < MAX_TELEMETRY_BYTES);
        let history = load_history(&data.0).await.unwrap();
        assert_eq!(history.telemetry_file_samples, MAX_SAMPLES);
        let history = Arc::new(Mutex::new(history));
        record_sample(&data.0, &history, telemetry_sample(MAX_SAMPLES as u128, 0))
            .await
            .unwrap();
        let (saved, records, _) = read_recent_telemetry(&path).await.unwrap();
        assert_eq!(records, MAX_SAMPLES / 2);
        assert_eq!(records, history.lock().await.telemetry_file_samples);
        assert_eq!(
            saved.samples.back().unwrap().sample.timestamp_ms,
            MAX_SAMPLES as u128
        );
        assert_eq!(
            saved.samples.front().unwrap().sample.timestamp_ms,
            (MAX_SAMPLES / 2 + 1) as u128
        );
    }

    #[tokio::test]
    async fn incomplete_tail_is_repaired_before_new_records_are_appended() {
        let data = TestData::new().await;
        let path = data.0.join("telemetry.jsonl");
        seed_telemetry(&path, 2, 3).await;
        let mut file = tokio::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .await
            .unwrap();
        file.write_all(b"{\"run_id\":").await.unwrap();
        file.flush().await.unwrap();
        drop(file);
        let history = load_history(&data.0).await.unwrap();
        assert_eq!(history.telemetry_file_samples, 2);
        let history = Arc::new(Mutex::new(history));
        record_sample(&data.0, &history, telemetry_sample(2, 3))
            .await
            .unwrap();
        let (saved, records, incomplete) = read_recent_telemetry(&path).await.unwrap();
        assert!(!incomplete);
        assert_eq!(records, 3);
        assert_eq!(saved.samples.back().unwrap().sample.timestamp_ms, 2);
    }

    #[tokio::test]
    async fn telemetry_reader_accepts_exact_record_limit_and_rejects_oversize_or_corruption() {
        let data = TestData::new().await;
        let path = data.0.join("telemetry.jsonl");
        let mut sample = telemetry_sample(0, 0);
        sample.run_id.clear();
        let base_bytes = serde_json::to_vec(&sample).unwrap().len() + 1;
        sample.run_id = "x".repeat(MAX_TELEMETRY_RECORD_BYTES - base_bytes);
        let history = Arc::new(Mutex::new(History::default()));
        record_sample(&data.0, &history, sample.clone())
            .await
            .unwrap();
        assert_eq!(
            tokio::fs::metadata(&path).await.unwrap().len(),
            MAX_TELEMETRY_RECORD_BYTES as u64
        );
        assert_eq!(read_recent_telemetry(&path).await.unwrap().1, 1);
        sample.run_id.push('x');
        assert!(record_sample(&data.0, &history, sample).await.is_err());
        assert_eq!(read_recent_telemetry(&path).await.unwrap().1, 1);

        tokio::fs::write(&path, vec![b'x'; MAX_TELEMETRY_RECORD_BYTES + 1])
            .await
            .unwrap();
        let error = read_recent_telemetry(&path).await.unwrap_err().to_string();
        assert!(error.contains("telemetry record exceeds"), "{error}");
        tokio::fs::write(&path, b"not-json\n").await.unwrap();
        let error = compact_telemetry(&path).await.unwrap_err().to_string();
        assert!(error.contains("invalid telemetry record"), "{error}");
        assert_eq!(tokio::fs::read(&path).await.unwrap(), b"not-json\n");
    }

    #[tokio::test]
    async fn compaction_write_failure_preserves_existing_telemetry() {
        let data = TestData::new().await;
        let path = data.0.join("telemetry.jsonl");
        seed_telemetry(&path, 2, 3).await;
        let original = tokio::fs::read(&path).await.unwrap();
        tokio::fs::create_dir(path.with_extension("jsonl.tmp"))
            .await
            .unwrap();
        assert!(compact_telemetry(&path).await.is_err());
        assert_eq!(tokio::fs::read(&path).await.unwrap(), original);
    }

    const CONTROL_GUEST_WAT: &str = r#"(module
      (import "host" "send_message" (func $send (param i32 i32 i32 i32 i32 i32) (result i32)))
      (memory (export "memory") 1)
      (data (i32.const 0) "hostrounds_configured")
      (data (i32.const 32) "health_ok")
      (global $bump (mut i32) (i32.const 1024))
      (func (export "alloc") (param $len i32) (result i32)
        (local $p i32)
        (local.set $p (global.get $bump))
        (global.set $bump (i32.add (local.get $p) (local.get $len)))
        (local.get $p))
      (func (export "handle_message")
        (param $ptr i32) (param $fl i32) (param $kl i32) (param $pl i32) (result i32)
        (if (i32.eq (local.get $kl) (i32.const 12))
          (then
            (drop (call $send (i32.const 0) (i32.const 4)
              (i32.const 32) (i32.const 9)
              (i32.add (local.get $ptr)
                (i32.add (local.get $fl) (local.get $kl)))
              (local.get $pl))))
          (else
            (drop (call $send (i32.const 0) (i32.const 4)
              (i32.const 4) (i32.const 17)
              (i32.add (local.get $ptr)
                (i32.add (local.get $fl) (local.get $kl)))
              (local.get $pl)))))
        (i32.const 0)))"#;

    #[test]
    fn default_run_config_is_valid() {
        RunConfig::default().validate().unwrap();
        for interval in [50, 10_000] {
            RunConfig {
                sample_interval_ms: interval,
                ..Default::default()
            }
            .validate()
            .unwrap();
        }
        assert!(RunConfig {
            sample_interval_ms: 10_001,
            ..Default::default()
        }
        .validate()
        .is_err());
    }

    #[test]
    fn invalid_resource_and_workload_limits_are_rejected() {
        let mut config = RunConfig::default();
        config.module_count = signal::MIN_MODULE_COUNT - 1;
        assert!(config.validate().is_err());
        config.module_count = signal::MAX_MODULE_COUNT + 1;
        assert!(config.validate().is_err());
        config.module_count = signal::DEFAULT_MODULE_COUNT;
        config.memory_mib = 0;
        assert!(config.validate().is_err());
        config.memory_mib = 64;
        config.payload_bytes = 1025;
        assert!(config.validate().is_err());
        config.payload_bytes = 256;
        config.sample_interval_ms = 49;
        assert!(config.validate().is_err());
        config.sample_interval_ms = 1000;
        config.traffic_batch_ms = 49;
        assert!(config.validate().is_err());
        config.traffic_batch_ms = 1001;
        assert!(config.validate().is_err());
        config.traffic_batch_ms = 50;
        config.round_trips = 0;
        assert!(config.validate().is_err());
        config.round_trips = 1001;
        assert!(config.validate().is_err());
        config.round_trips = 3;
        config.health_check_interval_secs = 0;
        assert!(config.validate().is_err());
        config.health_check_interval_secs = 5;
        config.max_restarts_per_guest = 101;
        assert!(config.validate().is_err());
    }

    #[test]
    fn json_payload_has_exact_size_and_roundtrips() {
        for size in [12, 64, 1024] {
            let payload = json_payload(size).unwrap();
            let serialized = serde_json::to_vec(&payload).unwrap();
            assert_eq!(serialized.len(), size);
            assert_eq!(
                serde_json::from_slice::<JsonPayload>(&serialized).unwrap(),
                payload
            );
        }
    }

    #[test]
    fn run_config_defaults_legacy_runs_to_byte_payloads() {
        let config: RunConfig = serde_json::from_str(
            r#"{"payload_bytes":256,"exchange_interval_ms":100,"sample_interval_ms":1000,"auto_stop_minutes":0,"memory_mib":64,"max_table_elements":10000,"epoch_interval_ms":10,"call_timeout_ms":5000}"#,
        )
        .unwrap();
        assert_eq!(config.payload_format, PayloadFormat::Bytes);
        assert_eq!(config.module_count, signal::DEFAULT_MODULE_COUNT);
        assert_eq!(config.round_trips, 3);
        assert_eq!(config.health_check_interval_secs, 5);
        assert_eq!(config.max_restarts_per_guest, 3);
        assert!(!config.message_trace_enabled);
    }

    #[test]
    fn run_config_accepts_json_payload_format() {
        let config: RunConfig = serde_json::from_str(
            r#"{"payload_bytes":256,"payload_format":"json","exchange_interval_ms":100,"sample_interval_ms":1000,"auto_stop_minutes":0,"memory_mib":64,"max_table_elements":10000,"epoch_interval_ms":10,"call_timeout_ms":5000}"#,
        )
        .unwrap();
        config.validate().unwrap();
        assert_eq!(config.payload_format, PayloadFormat::Json);
    }

    #[test]
    fn run_config_can_enable_message_tracing() {
        let config: RunConfig = serde_json::from_str(
            r#"{"payload_bytes":256,"message_trace_enabled":true,"exchange_interval_ms":100,"sample_interval_ms":1000,"auto_stop_minutes":0,"memory_mib":64,"max_table_elements":10000,"epoch_interval_ms":10,"call_timeout_ms":5000}"#,
        )
        .unwrap();
        assert!(config.message_trace_enabled);
    }

    #[tokio::test]
    async fn guest_accepts_heartbeat() {
        let sandbox = Sandbox::new(SandboxConfig::default()).unwrap();
        let supervisor = Supervisor::new(sandbox);
        supervisor
            .spawn_module(ModuleSpec::from_bytes("ping", CONTROL_GUEST_WAT))
            .await
            .unwrap();

        probe_guest(&supervisor, "ping", Duration::from_secs(2))
            .await
            .unwrap();
    }
}
