use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{ensure, Context, Result};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse};
use axum::routing::{get, post};
use axum::{Json, Router};
use host::router::{Envelope, HOST_ID};
use host::sandbox::{Sandbox, SandboxConfig};
use host::supervisor::{ModuleSpec, ModuleState, Supervisor};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::sync::{oneshot, Mutex};

const PAGE: &str = include_str!("../../../dashboard/index.html");
const MAX_SAMPLES: usize = 10_000;
const MAX_RUNS: usize = 100;
const MAX_TELEMETRY_BYTES: u64 = 8 * 1024 * 1024;
const MODULE_STOP_TIMEOUT: Duration = Duration::from_secs(2);
static RUN_COUNTER: AtomicU64 = AtomicU64::new(1);
const JSON_FIXED_BYTES: usize = 11;
const JSON_DATA_ALPHABET: &[u8] =
    b" !#$%&'()*+,-./0123456789:;<=>?@ABCDEFGHIJKLMNOPQRSTUVWXYZ[]^_`abcdefghijklmnopqrstuvwxyz{|}~";

#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum PayloadFormat {
    #[default]
    Bytes,
    Json,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct RunConfig {
    payload_bytes: usize,
    #[serde(default)]
    payload_format: PayloadFormat,
    exchange_interval_ms: u64,
    sample_interval_ms: u64,
    auto_stop_minutes: u64,
    memory_mib: usize,
    max_table_elements: usize,
    epoch_interval_ms: u64,
    call_timeout_ms: u64,
}

impl Default for RunConfig {
    fn default() -> Self {
        Self {
            payload_bytes: 256,
            payload_format: PayloadFormat::Bytes,
            exchange_interval_ms: 100,
            sample_interval_ms: 1000,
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
            (12..=1024).contains(&self.payload_bytes),
            "payload_bytes must be between 12 and 1024"
        );
        ensure!(
            (10..=5000).contains(&self.exchange_interval_ms),
            "exchange_interval_ms must be between 10 and 5000"
        );
        ensure!(
            (250..=10_000).contains(&self.sample_interval_ms),
            "sample_interval_ms must be between 250 and 10000"
        );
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
    exchanges_per_second: f64,
    rss_kb: u64,
    cpu_ms: u64,
    cpu_percent: f64,
    threads: u64,
    modules: Vec<ModuleMetric>,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct JsonPayload {
    data: String,
}

#[derive(Default)]
struct History {
    runs: VecDeque<RunRecord>,
    samples: VecDeque<MetricSample>,
}

#[derive(Clone)]
struct AppState {
    wasm_dir: PathBuf,
    data_dir: PathBuf,
    current: Arc<Mutex<Option<RunRecord>>>,
    stop: Arc<Mutex<Option<oneshot::Sender<()>>>>,
    history: Arc<Mutex<History>>,
}

#[derive(Serialize)]
struct DashboardSnapshot {
    current_run: Option<RunRecord>,
    recent_runs: Vec<RunRecord>,
    samples: Vec<MetricSample>,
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
        stop: Arc::new(Mutex::new(None)),
        history: Arc::new(Mutex::new(history)),
    };
    if recovered_runs {
        persist_runs(&state.data_dir, &state.history).await?;
    }

    let app = Router::new()
        .route("/", get(index))
        .route("/api/state", get(get_state))
        .route("/api/start", post(start_run))
        .route("/api/stop", post(stop_run))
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

async fn index() -> Html<&'static str> {
    Html(PAGE)
}

async fn get_state(State(state): State<AppState>) -> Json<DashboardSnapshot> {
    let current_run = state.current.lock().await.clone();
    let history = state.history.lock().await;
    let displayed_run_id = current_run
        .as_ref()
        .map(|run| run.id.as_str())
        .or_else(|| history.runs.back().map(|run| run.id.as_str()));
    let samples = displayed_run_id
        .map(|run_id| {
            let samples: Vec<_> = history
                .samples
                .iter()
                .filter(|sample| sample.run_id == run_id)
                .collect();
            let start = samples.len().saturating_sub(360);
            samples.into_iter().skip(start).cloned().collect()
        })
        .unwrap_or_default();
    Json(DashboardSnapshot {
        current_run,
        recent_runs: history.runs.iter().rev().cloned().collect(),
        samples,
    })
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

    let (stop_tx, stop_rx) = oneshot::channel();
    *state.stop.lock().await = Some(stop_tx);
    *current = Some(record.clone());
    drop(current);

    let response_record = record.clone();
    let worker_state = state.clone();
    tokio::spawn(async move {
        let outcome = run_workload(worker_state.clone(), record.clone(), stop_rx).await;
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
            let mut stop = worker_state.stop.lock().await;
            stop.take();
        }
        let mut current = worker_state.current.lock().await;
        *current = Some(finished.clone());
        update_run(&worker_state.history, finished).await;
        if let Err(error) = persist_runs(&worker_state.data_dir, &worker_state.history).await {
            eprintln!("[DASHBOARD] could not persist run history: {error:#}");
        }
        drop(current);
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

    let Some(stop) = state.stop.lock().await.take() else {
        return Err(ApiError {
            status: StatusCode::CONFLICT,
            error: "the active run is not accepting a stop request".into(),
        });
    };
    stop.send(()).map_err(|_| ApiError {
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
    Ok(Json(run))
}

#[derive(Clone, Copy)]
enum StopReason {
    Requested,
    Duration,
}

async fn run_workload(
    state: AppState,
    run: RunRecord,
    mut stop_rx: oneshot::Receiver<()>,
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
    let supervisor = Arc::new(Supervisor::new(sandbox));
    for name in ["ping", "pong"] {
        let path = state.wasm_dir.join(format!("guest_{name}.wasm"));
        supervisor
            .spawn_module(ModuleSpec::from_path(name, path))
            .await?;
    }

    let payload = match config.payload_format {
        PayloadFormat::Bytes => WorkloadPayload::Bytes(vec![b'a'; config.payload_bytes]),
        PayloadFormat::Json => WorkloadPayload::Json(json_payload(config.payload_bytes)?),
    };
    let mut exchange_timer =
        tokio::time::interval(Duration::from_millis(config.exchange_interval_ms));
    exchange_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut sample_timer = tokio::time::interval(Duration::from_millis(config.sample_interval_ms));
    sample_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let started = Instant::now();
    let auto_stop = (config.auto_stop_minutes > 0)
        .then(|| started + Duration::from_secs(config.auto_stop_minutes * 60));
    let mut exchanges_total = 0u64;
    let mut previous_exchanges = 0u64;
    let mut previous_sample = Instant::now();
    let mut previous_cpu_ms = process_stats().1;
    let mut latest_latency_us = None;
    let stop_reason = loop {
        tokio::select! {
            _ = &mut stop_rx => break StopReason::Requested,
            _ = async {
                if let Some(deadline) = auto_stop {
                    tokio::time::sleep_until(deadline.into()).await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => break StopReason::Duration,
            _ = exchange_timer.tick() => {
                let result = tokio::select! {
                    _ = &mut stop_rx => break StopReason::Requested,
                    result = exchange(&supervisor, &payload, Duration::from_millis(config.call_timeout_ms)) => result,
                };
                latest_latency_us = Some(result?);
                exchanges_total += 1;
            }
            _ = sample_timer.tick() => {
                let (rss_kb, cpu_ms, threads) = process_stats();
                let modules = supervisor.list_modules().into_iter().map(|module| ModuleMetric {
                    id: module.id,
                    state: format!("{:?}", module.state),
                    messages_received: module.messages_received,
                    messages_sent: module.messages_sent,
                    busy_micros: module.busy_micros,
                    memory_bytes: module.memory_bytes,
                    peak_memory_bytes: module.peak_memory_bytes,
                }).collect();
                let elapsed = previous_sample.elapsed().as_secs_f64().max(0.001);
                let cpu_percent = cpu_ms.saturating_sub(previous_cpu_ms) as f64
                    / (elapsed * 10.0);
                let sample = MetricSample {
                    run_id: run.id.clone(),
                    timestamp_ms: now_ms(),
                    latest_latency_us,
                    exchanges_total,
                    exchanges_per_second: (exchanges_total - previous_exchanges) as f64 / elapsed,
                    rss_kb,
                    cpu_ms,
                    cpu_percent,
                    threads,
                    modules,
                };
                previous_exchanges = exchanges_total;
                previous_sample = Instant::now();
                previous_cpu_ms = cpu_ms;
                record_sample(&state.data_dir, &state.history, sample).await?;
            }
        }
    };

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
    Ok(stop_reason)
}

enum WorkloadPayload {
    Bytes(Vec<u8>),
    Json(JsonPayload),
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

async fn exchange(
    supervisor: &Supervisor,
    payload: &WorkloadPayload,
    timeout: Duration,
) -> Result<u128> {
    let started = Instant::now();
    match payload {
        WorkloadPayload::Bytes(bytes) => {
            supervisor
                .send_to_module(
                    "ping",
                    Envelope::new(HOST_ID, "ping", "start", bytes.clone()),
                )
                .await?;
            let done = supervisor
                .recv_host(timeout.saturating_mul(8))
                .await
                .context("timed out waiting for ping-pong response")?;
            let mut transformed = bytes.to_ascii_uppercase();
            transformed.extend_from_slice(b"!!!");
            let mut expected = b"count=3;".to_vec();
            expected.extend_from_slice(&transformed);
            ensure!(
                done.from == "ping" && done.kind == "done" && done.payload == expected,
                "invalid ping-pong response"
            );
        }
        WorkloadPayload::Json(object) => {
            let payload = serde_json::to_vec(object).context("could not serialize JSON payload")?;
            supervisor
                .send_to_module(
                    "ping",
                    Envelope::new(HOST_ID, "ping", "json_start", payload),
                )
                .await?;
            let done = supervisor
                .recv_host(timeout.saturating_mul(8))
                .await
                .context("timed out waiting for JSON ping-pong response")?;
            ensure!(
                done.from == "ping" && done.kind == "json_done",
                "unexpected JSON response from {} with kind {}",
                done.from,
                done.kind
            );
            let returned: JsonPayload =
                serde_json::from_slice(&done.payload).context("module returned invalid JSON")?;
            ensure!(
                returned == *object,
                "JSON payload changed during guest exchange"
            );
        }
    }
    Ok(started.elapsed().as_micros())
}

async fn record_sample(
    data_dir: &Path,
    history: &Arc<Mutex<History>>,
    sample: MetricSample,
) -> Result<()> {
    let mut line = serde_json::to_vec(&sample)?;
    line.push(b'\n');
    let path = data_dir.join("telemetry.jsonl");
    let mut file = tokio::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .await
        .with_context(|| format!("could not open telemetry file {}", path.display()))?;
    file.write_all(&line).await?;
    file.flush().await?;
    {
        let mut history = history.lock().await;
        history.samples.push_back(sample);
        while history.samples.len() > MAX_SAMPLES {
            history.samples.pop_front();
        }
    }
    if tokio::fs::metadata(&path).await?.len() > MAX_TELEMETRY_BYTES {
        compact_telemetry(&path).await?;
    }
    Ok(())
}

async fn compact_telemetry(path: &Path) -> Result<()> {
    let contents = tokio::fs::read_to_string(path)
        .await
        .with_context(|| format!("could not read telemetry file {}", path.display()))?;
    let lines: Vec<&str> = contents.lines().rev().take(MAX_SAMPLES).collect();
    let mut compacted = lines.into_iter().rev().collect::<Vec<_>>().join("\n");
    if !compacted.is_empty() {
        compacted.push('\n');
    }
    let temporary = path.with_extension("jsonl.tmp");
    tokio::fs::write(&temporary, compacted).await?;
    tokio::fs::rename(temporary, path).await?;
    Ok(())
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
        let contents = tokio::fs::read_to_string(&telemetry_path).await?;
        let mut lines: Vec<&str> = contents.split_terminator('\n').collect();
        if !contents.is_empty() && !contents.ends_with('\n') {
            eprintln!(
                "[DASHBOARD] ignoring an incomplete final telemetry record in {}",
                telemetry_path.display()
            );
            lines.pop();
        }
        let start = lines.len().saturating_sub(MAX_SAMPLES);
        for line in lines.into_iter().skip(start) {
            let sample = serde_json::from_str(line).with_context(|| {
                format!("invalid telemetry record in {}", telemetry_path.display())
            })?;
            history.samples.push_back(sample);
        }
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

    #[test]
    fn default_run_config_is_valid() {
        RunConfig::default().validate().unwrap();
    }

    #[test]
    fn invalid_resource_and_workload_limits_are_rejected() {
        let mut config = RunConfig::default();
        config.memory_mib = 0;
        assert!(config.validate().is_err());
        config.memory_mib = 64;
        config.payload_bytes = 1025;
        assert!(config.validate().is_err());
        config.payload_bytes = 256;
        config.sample_interval_ms = 249;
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
    }
}
