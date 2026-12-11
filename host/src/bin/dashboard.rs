use std::collections::HashMap;
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{ensure, Context, Result};
use axum::extract::{Path as AxumPath, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse};
use axum::routing::{get, post};
use axum::{Json, Router};
use host::router::{Envelope, HOST_ID};
use host::sandbox::{Sandbox, SandboxConfig};
use host::supervisor::{ModuleSpec, ModuleState, Supervisor};
use serde::{Deserialize, Serialize};
use tokio::io::AsyncWriteExt;
use tokio::sync::{mpsc, Mutex};

const PAGE: &str = include_str!("../../../dashboard/index.html");
const MAX_SAMPLES: usize = 10_000;
const MAX_RUNS: usize = 100;
const MAX_TELEMETRY_BYTES: u64 = 8 * 1024 * 1024;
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
    payload_bytes: usize,
    #[serde(default)]
    payload_format: PayloadFormat,
    #[serde(default = "default_round_trips")]
    round_trips: u32,
    #[serde(default = "default_health_check_interval_secs")]
    health_check_interval_secs: u64,
    #[serde(default = "default_max_restarts_per_guest")]
    max_restarts_per_guest: u32,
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
            round_trips: default_round_trips(),
            health_check_interval_secs: default_health_check_interval_secs(),
            max_restarts_per_guest: default_max_restarts_per_guest(),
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
    control: Arc<Mutex<Option<mpsc::Sender<RunCommand>>>>,
    history: Arc<Mutex<History>>,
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
        .route("/api/guests/{module_id}/kill", post(kill_guest))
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

    let (control_tx, control_rx) = mpsc::channel(16);
    *state.control.lock().await = Some(control_tx);
    *current = Some(record.clone());
    drop(current);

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
    Ok(Json(run))
}

async fn kill_guest(
    State(state): State<AppState>,
    AxumPath(module_id): AxumPath<String>,
) -> Result<Json<RunActionResponse>, ApiError> {
    if !matches!(module_id.as_str(), "ping" | "pong") {
        return Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            error: "module_id must be ping or pong".into(),
        });
    }
    if !state
        .current
        .lock()
        .await
        .as_ref()
        .is_some_and(|run| run.status == "running")
    {
        return Err(ApiError {
            status: StatusCode::CONFLICT,
            error: "there is no active run".into(),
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

async fn configure_rounds(supervisor: &Supervisor, rounds: u32, timeout: Duration) -> Result<()> {
    let payload = rounds.to_le_bytes();
    supervisor
        .send_to_module(
            "ping",
            Envelope::new(HOST_ID, "ping", "configure_rounds", payload.to_vec()),
        )
        .await?;
    wait_for_guest_message(
        supervisor,
        "ping",
        "rounds_configured",
        Some(&payload),
        timeout,
    )
    .await?;
    Ok(())
}

async fn check_guest_health(
    state: &AppState,
    supervisor: &Supervisor,
    timeout_ms: u64,
    round_trips: u32,
    max_restarts: u32,
    restart_counts: &mut HashMap<String, u32>,
    health_states: &mut HashMap<String, &'static str>,
) -> Result<bool> {
    let mut recovered = false;
    for module_id in ["ping", "pong"] {
        let is_running = supervisor
            .list_modules()
            .into_iter()
            .find(|module| module.id == module_id)
            .is_some_and(|module| module.state == ModuleState::Running);
        let probe = if is_running {
            probe_guest(supervisor, module_id, Duration::from_millis(timeout_ms)).await
        } else {
            Err(anyhow::anyhow!("module is not running"))
        };
        match probe {
            Ok(()) => {
                health_states.insert(module_id.to_string(), "healthy");
            }
            Err(error) => {
                eprintln!("[HEALTH] {module_id} is unhealthy: {error:#}");
                health_states.insert(module_id.to_string(), "unhealthy");
                restart_guest(
                    state,
                    supervisor,
                    module_id,
                    timeout_ms,
                    round_trips,
                    max_restarts,
                    restart_counts,
                    health_states,
                )
                .await?;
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
    state: &AppState,
    supervisor: &Supervisor,
    module_id: &str,
    timeout_ms: u64,
    round_trips: u32,
    max_restarts: u32,
    restart_counts: &mut HashMap<String, u32>,
    health_states: &mut HashMap<String, &'static str>,
) -> Result<()> {
    loop {
        let module_state = supervisor
            .list_modules()
            .into_iter()
            .find(|module| module.id == module_id)
            .map(|module| module.state);
        if module_state == Some(ModuleState::Running) {
            supervisor
                .kill_module(module_id)
                .await
                .with_context(|| format!("could not stop unhealthy guest {module_id}"))?;
        }

        let attempts = restart_counts.entry(module_id.to_string()).or_default();
        ensure!(
            *attempts < max_restarts,
            "guest {module_id} exhausted its restart budget ({max_restarts})"
        );
        *attempts += 1;
        let attempt = *attempts;
        health_states.insert(module_id.to_string(), "recovering");

        let backoff_ms = 100u64.saturating_mul(1u64 << attempt.saturating_sub(1).min(4));
        tokio::time::sleep(Duration::from_millis(backoff_ms)).await;
        let path = state.wasm_dir.join(format!("guest_{module_id}.wasm"));
        match supervisor
            .spawn_module(ModuleSpec::from_path(module_id, path))
            .await
        {
            Ok(_) => {
                let ready = async {
                    if module_id == "ping" {
                        configure_rounds(
                            supervisor,
                            round_trips,
                            Duration::from_millis(timeout_ms),
                        )
                        .await?;
                    }
                    probe_guest(supervisor, module_id, Duration::from_millis(timeout_ms)).await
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
    let supervisor = Arc::new(Supervisor::new(sandbox));
    for name in ["ping", "pong"] {
        let path = state.wasm_dir.join(format!("guest_{name}.wasm"));
        supervisor
            .spawn_module(ModuleSpec::from_path(name, path))
            .await?;
    }
    configure_rounds(
        &supervisor,
        config.round_trips,
        Duration::from_millis(config.call_timeout_ms),
    )
    .await?;

    let payload = match config.payload_format {
        PayloadFormat::Bytes => WorkloadPayload::Bytes(vec![b'a'; config.payload_bytes]),
        PayloadFormat::Json => WorkloadPayload::Json(json_payload(config.payload_bytes)?),
    };
    let mut restart_counts = HashMap::from([("ping".to_string(), 0), ("pong".to_string(), 0)]);
    let mut health_states = HashMap::from([
        ("ping".to_string(), "healthy"),
        ("pong".to_string(), "healthy"),
    ]);
    check_guest_health(
        &state,
        &supervisor,
        config.call_timeout_ms,
        config.round_trips,
        config.max_restarts_per_guest,
        &mut restart_counts,
        &mut health_states,
    )
    .await?;
    let (rss_kb, cpu_ms, threads) = process_stats();
    record_sample(
        &state.data_dir,
        &state.history,
        MetricSample {
            run_id: run.id.clone(),
            timestamp_ms: now_ms(),
            latest_latency_us: None,
            exchanges_total: 0,
            exchanges_per_second: 0.0,
            rss_kb,
            cpu_ms,
            cpu_percent: 0.0,
            threads,
            modules: module_metrics(&supervisor, &health_states, &restart_counts),
        },
    )
    .await?;
    let mut exchange_timer =
        tokio::time::interval(Duration::from_millis(config.exchange_interval_ms));
    exchange_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut sample_timer = tokio::time::interval(Duration::from_millis(config.sample_interval_ms));
    sample_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut health_timer =
        tokio::time::interval(Duration::from_secs(config.health_check_interval_secs));
    health_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    health_timer.tick().await;
    sample_timer.tick().await;
    let started = Instant::now();
    let auto_stop = (config.auto_stop_minutes > 0)
        .then(|| started + Duration::from_secs(config.auto_stop_minutes * 60));
    let mut exchanges_total = 0u64;
    let mut previous_exchanges = 0u64;
    let mut previous_sample = Instant::now();
    let mut previous_cpu_ms = cpu_ms;
    let mut latest_latency_us = None;
    let stop_reason = 'run: loop {
        tokio::select! {
            command = commands.recv() => {
                match command {
                    Some(RunCommand::Stop) => break 'run Ok(StopReason::Requested),
                    Some(RunCommand::Kill(module_id)) => {
                        health_states.insert(module_id.clone(), "recovering");
                        restart_guest(
                            &state,
                            &supervisor,
                            &module_id,
                            config.call_timeout_ms,
                            config.round_trips,
                            config.max_restarts_per_guest,
                            &mut restart_counts,
                            &mut health_states,
                        ).await?;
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
                let exchange_future = exchange(
                    &supervisor,
                    &payload,
                    config.round_trips,
                    Duration::from_millis(config.call_timeout_ms),
                );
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
                if stop_after_exchange {
                    break 'run Ok(StopReason::Requested);
                }
                if let Some(module_id) = pending_kill {
                    health_states.insert(module_id.clone(), "recovering");
                    restart_guest(
                        &state,
                        &supervisor,
                        &module_id,
                        config.call_timeout_ms,
                        config.round_trips,
                        config.max_restarts_per_guest,
                        &mut restart_counts,
                        &mut health_states,
                    ).await?;
                }
                match result {
                    Ok(latency) => {
                        latest_latency_us = Some(latency);
                        exchanges_total += 1;
                    }
                    Err(error) => {
                        eprintln!("[DASHBOARD] exchange failed; probing guests: {error:#}");
                        let recovered = check_guest_health(
                            &state,
                            &supervisor,
                            config.call_timeout_ms,
                            config.round_trips,
                            config.max_restarts_per_guest,
                            &mut restart_counts,
                            &mut health_states,
                        ).await?;
                        if !recovered {
                            break 'run Err(error);
                        }
                    }
                }
            }
            _ = health_timer.tick() => {
                check_guest_health(
                    &state,
                    &supervisor,
                    config.call_timeout_ms,
                    config.round_trips,
                    config.max_restarts_per_guest,
                    &mut restart_counts,
                    &mut health_states,
                ).await?;
            }
            _ = sample_timer.tick() => {
                let (rss_kb, cpu_ms, threads) = process_stats();
                let modules = module_metrics(&supervisor, &health_states, &restart_counts);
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
    let (rss_kb, cpu_ms, threads) = process_stats();
    let elapsed = previous_sample.elapsed().as_secs_f64().max(0.001);
    record_sample(
        &state.data_dir,
        &state.history,
        MetricSample {
            run_id: run.id.clone(),
            timestamp_ms: now_ms(),
            latest_latency_us,
            exchanges_total,
            exchanges_per_second: (exchanges_total - previous_exchanges) as f64 / elapsed,
            rss_kb,
            cpu_ms,
            cpu_percent: cpu_ms.saturating_sub(previous_cpu_ms) as f64 / (elapsed * 10.0),
            threads,
            modules: module_metrics(&supervisor, &health_states, &restart_counts),
        },
    )
    .await?;
    let stop_reason = stop_reason?;
    Ok(stop_reason)
}

enum WorkloadPayload {
    Bytes(Vec<u8>),
    Json(JsonPayload),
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

async fn exchange(
    supervisor: &Supervisor,
    payload: &WorkloadPayload,
    rounds: u32,
    timeout: Duration,
) -> Result<u128> {
    let started = Instant::now();
    let exchange_timeout = timeout.saturating_mul(rounds.saturating_mul(2).saturating_add(2));
    match payload {
        WorkloadPayload::Bytes(bytes) => {
            supervisor
                .send_to_module(
                    "ping",
                    Envelope::new(HOST_ID, "ping", "start", bytes.clone()),
                )
                .await?;
            let done = wait_for_guest_message(supervisor, "ping", "done", None, exchange_timeout)
                .await
                .context("waiting for ping-pong response")?;
            let mut transformed = bytes.to_ascii_uppercase();
            transformed.extend_from_slice(b"!!!");
            let mut expected = format!("count={rounds};").into_bytes();
            expected.extend_from_slice(&transformed);
            ensure!(done.payload == expected, "invalid ping-pong response");
        }
        WorkloadPayload::Json(object) => {
            let payload = serde_json::to_vec(object).context("could not serialize JSON payload")?;
            supervisor
                .send_to_module(
                    "ping",
                    Envelope::new(HOST_ID, "ping", "json_start", payload),
                )
                .await?;
            let done =
                wait_for_guest_message(supervisor, "ping", "json_done", None, exchange_timeout)
                    .await
                    .context("waiting for JSON ping-pong response")?;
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
        config.sample_interval_ms = 1000;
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
        assert_eq!(config.round_trips, 3);
        assert_eq!(config.health_check_interval_secs, 5);
        assert_eq!(config.max_restarts_per_guest, 3);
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

    #[tokio::test]
    async fn guest_accepts_round_configuration_and_heartbeat() {
        let sandbox = Sandbox::new(SandboxConfig::default()).unwrap();
        let supervisor = Supervisor::new(sandbox);
        supervisor
            .spawn_module(ModuleSpec::from_bytes("ping", CONTROL_GUEST_WAT))
            .await
            .unwrap();

        configure_rounds(&supervisor, 1000, Duration::from_secs(2))
            .await
            .unwrap();
        probe_guest(&supervisor, "ping", Duration::from_secs(2))
            .await
            .unwrap();
    }
}
