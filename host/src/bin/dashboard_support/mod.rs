use super::*;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::Query;
use axum::http::{header, HeaderMap};
use tokio::sync::{broadcast, oneshot, Semaphore};

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub(super) struct BatchWindow {
    count: usize,
    p50_us: u128,
    p95_us: u128,
    p99_us: u128,
    min_us: u128,
    max_us: u128,
}

impl BatchWindow {
    fn from_values(values: &VecDeque<u128>) -> Option<Self> {
        if values.is_empty() {
            return None;
        }
        let mut sorted: Vec<_> = values.iter().copied().collect();
        sorted.sort_unstable();
        let percentile = |percent: usize| sorted[(sorted.len() * percent).div_ceil(100) - 1];
        Some(Self {
            count: sorted.len(),
            p50_us: percentile(50),
            p95_us: percentile(95),
            p99_us: percentile(99),
            min_us: sorted[0],
            max_us: sorted[sorted.len() - 1],
        })
    }
}

struct StreamInner {
    sequence: u64,
    sender: broadcast::Sender<Arc<String>>,
}

pub(super) struct StreamHub {
    inner: Mutex<StreamInner>,
    clients: Arc<Semaphore>,
}

#[derive(Serialize)]
struct Frame<T> {
    version: u8,
    sequence: u64,
    #[serde(rename = "type")]
    kind: &'static str,
    data: T,
}

impl StreamHub {
    pub(super) fn new() -> Self {
        let (sender, _) = broadcast::channel(128);
        Self {
            inner: Mutex::new(StreamInner {
                sequence: 0,
                sender,
            }),
            clients: Arc::new(Semaphore::new(32)),
        }
    }

    pub(super) async fn publish<T: Serialize>(&self, kind: &'static str, data: T) -> Result<()> {
        let mut inner = self.inner.lock().await;
        inner.sequence += 1;
        let encoded = serde_json::to_string(&Frame {
            version: 1,
            sequence: inner.sequence,
            kind,
            data,
        })?;
        // No connected clients is normal; the snapshot remains authoritative.
        let _ = inner.sender.send(Arc::new(encoded));
        Ok(())
    }
}

pub(super) async fn snapshot(state: &AppState) -> DashboardSnapshot {
    let inner = state.stream.inner.lock().await;
    snapshot_data(state, inner.sequence).await
}

pub(super) async fn publish_run(state: &AppState) -> Result<()> {
    let data = snapshot(state).await;
    state.stream.publish("run", data).await
}

fn same_origin(headers: &HeaderMap) -> bool {
    let Some(host) = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let Some(origin) = headers
        .get(header::ORIGIN)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    origin == format!("http://{host}") || origin == format!("https://{host}")
}

pub(super) async fn websocket(
    State(state): State<AppState>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Result<axum::response::Response, ApiError> {
    if !same_origin(&headers) {
        return Err(ApiError {
            status: StatusCode::FORBIDDEN,
            error: "WebSocket Origin must match the dashboard host".into(),
        });
    }
    let permit = state
        .stream
        .clients
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            error: "dashboard connection limit reached".into(),
        })?;
    Ok(upgrade
        .max_message_size(128)
        .max_frame_size(128)
        .on_upgrade(move |socket| async move {
            let _permit = permit;
            if let Err(error) = serve_socket(socket, state).await {
                eprintln!("[DASHBOARD] WebSocket disconnected: {error:#}");
            }
        }))
}

async fn send(socket: &mut WebSocket, message: Message) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), socket.send(message))
        .await
        .context("WebSocket client write timed out")?
        .context("WebSocket write failed")
}

async fn send_snapshot(socket: &mut WebSocket, state: &AppState) -> Result<u64> {
    let data = snapshot(state).await;
    let sequence = data.sequence;
    send(
        socket,
        Message::Text(
            serde_json::to_string(&Frame {
                version: 1,
                sequence,
                kind: "snapshot",
                data,
            })?
            .into(),
        ),
    )
    .await?;
    Ok(sequence)
}

async fn serve_socket(mut socket: WebSocket, state: AppState) -> Result<()> {
    let mut receiver = state.stream.inner.lock().await.sender.subscribe();
    let mut watermark = send_snapshot(&mut socket, &state).await?;
    let mut heartbeat = tokio::time::interval(Duration::from_secs(10));
    let mut last_received = Instant::now();
    loop {
        tokio::select! {
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Text(text))) if text == "resync" => {
                        last_received = Instant::now();
                        watermark = send_snapshot(&mut socket, &state).await?;
                    }
                    Some(Ok(Message::Ping(data))) => {
                        last_received = Instant::now();
                        send(&mut socket, Message::Pong(data)).await?;
                    }
                    Some(Ok(Message::Pong(_))) => last_received = Instant::now(),
                    Some(Ok(Message::Close(_))) | None => return Ok(()),
                    Some(Err(error)) => return Err(error.into()),
                    _ => anyhow::bail!("unsupported WebSocket command"),
                }
            }
            event = receiver.recv() => {
                match event {
                    Ok(encoded) => {
                        let value: serde_json::Value = serde_json::from_str(&encoded)?;
                        if value["sequence"].as_u64().context("missing stream sequence")? > watermark {
                            send(&mut socket, Message::Text(encoded.as_str().into())).await?;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(dropped)) => {
                        let gap = Frame {
                            version: 1, sequence: watermark, kind: "gap",
                            data: serde_json::json!({"reason":"slow client lost stream events","dropped":dropped}),
                        };
                        send(&mut socket, Message::Text(serde_json::to_string(&gap)?.into())).await?;
                        watermark = send_snapshot(&mut socket, &state).await?;
                    }
                    Err(broadcast::error::RecvError::Closed) => return Ok(()),
                }
            }
            _ = heartbeat.tick() => {
                ensure!(last_received.elapsed() < Duration::from_secs(40), "WebSocket client idle timeout");
                send(&mut socket, Message::Ping(Vec::new().into())).await?;
            }
        }
    }
}

#[derive(Default, Deserialize)]
pub(super) struct HistoryQuery {
    limit: Option<usize>,
    from_ms: Option<u128>,
    to_ms: Option<u128>,
    format: Option<String>,
}

#[derive(Serialize)]
pub(super) struct RunSamples {
    run: RunRecord,
    samples: Vec<MetricSample>,
    retained_samples: usize,
    limited: bool,
}

async fn selected_samples(
    state: &AppState,
    run_id: &str,
    query: &HistoryQuery,
) -> Result<RunSamples, ApiError> {
    let limit = query.limit.unwrap_or(MAX_SAMPLES);
    if limit == 0
        || limit > MAX_SAMPLES
        || matches!((query.from_ms, query.to_ms), (Some(from), Some(to)) if from > to)
    {
        return Err(ApiError {
            status: StatusCode::BAD_REQUEST,
            error: "invalid history range or limit (1-10000)".into(),
        });
    }
    let history = state.history.lock().await;
    let run = history
        .runs
        .iter()
        .find(|run| run.id == run_id)
        .cloned()
        .ok_or_else(|| ApiError {
            status: StatusCode::NOT_FOUND,
            error: "run is no longer retained".into(),
        })?;
    let retained_samples = history
        .telemetry
        .samples
        .iter()
        .filter(|entry| entry.sample.run_id == run_id)
        .count();
    let mut samples: Vec<_> = history
        .telemetry
        .samples
        .iter()
        .map(|entry| &entry.sample)
        .filter(|sample| {
            sample.run_id == run_id
                && query.from_ms.is_none_or(|from| sample.timestamp_ms >= from)
                && query.to_ms.is_none_or(|to| sample.timestamp_ms <= to)
        })
        .cloned()
        .collect();
    let limited = samples.len() > limit;
    if limited {
        samples.drain(..samples.len() - limit);
    }
    Ok(RunSamples {
        run,
        samples,
        retained_samples,
        limited,
    })
}

pub(super) async fn run_samples(
    State(state): State<AppState>,
    AxumPath(run_id): AxumPath<String>,
    Query(query): Query<HistoryQuery>,
) -> Result<Json<RunSamples>, ApiError> {
    Ok(Json(selected_samples(&state, &run_id, &query).await?))
}

fn csv_cell(value: &str) -> String {
    let safe = if value.starts_with(['=', '+', '-', '@', '\t', '\r']) {
        format!("'{value}")
    } else {
        value.to_string()
    };
    format!("\"{}\"", safe.replace('"', "\"\""))
}

pub(super) async fn export_run(
    State(state): State<AppState>,
    AxumPath(run_id): AxumPath<String>,
    Query(query): Query<HistoryQuery>,
) -> Result<axum::response::Response, ApiError> {
    let data = selected_samples(&state, &run_id, &query).await?;
    let format = query.format.as_deref().unwrap_or("json");
    let (content_type, body) = match format {
        "json" => (
            "application/json",
            serde_json::to_string(&data).map_err(|error| internal_api_error(error.into()))?,
        ),
        "csv" => {
            let mut csv = String::from("run_id,timestamp_ms,latest_batch_latency_us,exchanges_total,trips_total,exchanges_per_second,rss_kb,cpu_ms,cpu_percent,threads,module_id,state,health,restart_count,messages_received,messages_sent,busy_micros,memory_bytes,peak_memory_bytes\n");
            for sample in &data.samples {
                for module in &sample.modules {
                    csv.push_str(&format!(
                        "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}\n",
                        csv_cell(&sample.run_id),
                        sample.timestamp_ms,
                        sample
                            .latest_latency_us
                            .map(|value| value.to_string())
                            .unwrap_or_default(),
                        sample.exchanges_total,
                        sample.trips_total,
                        sample.exchanges_per_second,
                        sample.rss_kb,
                        sample.cpu_ms,
                        sample.cpu_percent,
                        sample.threads,
                        csv_cell(&module.id),
                        csv_cell(&module.state),
                        csv_cell(&module.health),
                        module.restart_count,
                        module.messages_received,
                        module.messages_sent,
                        module.busy_micros,
                        module.memory_bytes,
                        module.peak_memory_bytes
                    ));
                }
            }
            ("text/csv; charset=utf-8", csv)
        }
        _ => {
            return Err(ApiError {
                status: StatusCode::BAD_REQUEST,
                error: "export format must be json or csv".into(),
            })
        }
    };
    Ok((
        [
            (header::CONTENT_TYPE, content_type),
            (
                header::CONTENT_DISPOSITION,
                if format == "csv" {
                    "attachment; filename=\"telemetry.csv\""
                } else {
                    "attachment; filename=\"telemetry.json\""
                },
            ),
        ],
        body,
    )
        .into_response())
}

#[derive(Default)]
pub(super) struct WorkMetrics {
    pub(super) exchanges_total: u64,
    pub(super) trips_total: u64,
    pub(super) latest_latency_us: Option<u128>,
    pub(super) latencies: VecDeque<u128>,
    pub(super) health: HashMap<String, &'static str>,
    pub(super) restarts: HashMap<String, u32>,
}

pub(super) struct Collector {
    stop: Option<oneshot::Sender<()>>,
    task: Option<tokio::task::JoinHandle<Result<()>>>,
}

impl Drop for Collector {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl Collector {
    pub(super) async fn wait_failure(&mut self) -> Result<()> {
        let result = self
            .task
            .as_mut()
            .context("telemetry collector missing")?
            .await;
        self.task.take();
        result.context("telemetry collector task failed")?
    }

    pub(super) async fn finish(mut self) -> Result<()> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = self.task.take() {
            task.await.context("telemetry collector task failed")??;
        }
        Ok(())
    }
}

pub(super) async fn update_recovery(
    work: &Mutex<WorkMetrics>,
    health: &HashMap<String, &'static str>,
    restarts: &HashMap<String, u32>,
) {
    let mut work = work.lock().await;
    work.health.clone_from(health);
    work.restarts.clone_from(restarts);
}

pub(super) async fn collect(
    state: AppState,
    run: RunRecord,
    supervisor: Arc<Supervisor>,
    work: Arc<Mutex<WorkMetrics>>,
) -> Collector {
    let (stop, mut stopped) = oneshot::channel();
    let (rates_tx, mut rates) = tokio::sync::watch::channel(SamplingRates {
        sample_interval_ms: run.config.sample_interval_ms,
        traffic_batch_ms: run.config.traffic_batch_ms,
    });
    *state.sampling.lock().await = Some(rates_tx);
    let (mut traffic, counters) = supervisor.router().observe(1024);
    let task = tokio::spawn(async move {
        struct ObservationGuard(Arc<Supervisor>);
        impl Drop for ObservationGuard {
            fn drop(&mut self) {
                self.0.router().stop_observing();
            }
        }
        let _guard = ObservationGuard(supervisor.clone());
        let timer = |ms: u64| {
            let mut timer = tokio::time::interval(Duration::from_millis(ms));
            timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            timer
        };
        let mut sampling = timer(run.config.sample_interval_ms);
        let mut traffic_timer = timer(run.config.traffic_batch_ms);
        let mut rates_open = true;
        let mut previous = Instant::now();
        let mut previous_cpu = process_stats().1;
        let mut previous_exchanges = 0;
        let mut dropped = 0;
        loop {
            tokio::select! {
                biased;
                _ = &mut stopped => break,
                changed = rates.changed(), if rates_open => {
                    if changed.is_err() {
                        rates_open = false;
                        continue;
                    }
                    let next = *rates.borrow_and_update();
                    if sampling.period() != Duration::from_millis(next.sample_interval_ms) {
                        sampling = timer(next.sample_interval_ms);
                        sampling.reset();
                    }
                    if traffic_timer.period() != Duration::from_millis(next.traffic_batch_ms) {
                        traffic_timer = timer(next.traffic_batch_ms);
                    }
                }
                _ = sampling.tick() => {
                    let (rss_kb, cpu_ms, threads) = process_stats();
                    let work = work.lock().await;
                    let elapsed = previous.elapsed().as_secs_f64().max(0.001);
                    let sample = MetricSample {
                        run_id: run.id.clone(), timestamp_ms: now_ms(),
                        latest_latency_us: work.latest_latency_us,
                        exchanges_total: work.exchanges_total, trips_total: work.trips_total,
                        exchanges_per_second: work.exchanges_total.saturating_sub(previous_exchanges) as f64 / elapsed,
                        rss_kb, cpu_ms, threads,
                        cpu_percent: cpu_ms.saturating_sub(previous_cpu) as f64 / (elapsed * 10.0),
                        modules: module_metrics(&supervisor, &work.health, &work.restarts),
                        latency_window: BatchWindow::from_values(&work.latencies), routing: Some(counters.snapshot()),
                    };
                    previous_exchanges = work.exchanges_total;
                    drop(work);
                    previous = Instant::now();
                    previous_cpu = cpu_ms;
                    record_sample(&state.data_dir, &state.history, sample.clone()).await?;
                    state.stream.publish("sample", sample).await?;
                }
                _ = traffic_timer.tick() => {
                    let mut events = Vec::new();
                    for _ in 0..128 {
                        match traffic.try_recv() {
                            Ok(event) => events.push(event),
                            Err(_) => break,
                        }
                    }
                    let total = counters.snapshot().dropped;
                    if !events.is_empty() || total != dropped {
                        state.stream.publish("traffic", serde_json::json!({
                            "run_id":run.id, "events":events, "dropped":total.saturating_sub(dropped)
                        })).await?;
                        dropped = total;
                    }
                }
            }
        }
        supervisor.router().stop_observing();
        loop {
            let mut events = Vec::new();
            for _ in 0..128 {
                match traffic.try_recv() {
                    Ok(event) => events.push(event),
                    Err(_) => break,
                }
            }
            let total = counters.snapshot().dropped;
            if events.is_empty() && total == dropped {
                break;
            }
            state
                .stream
                .publish(
                    "traffic",
                    serde_json::json!({
                        "run_id":run.id, "events":events, "dropped":total.saturating_sub(dropped)
                    }),
                )
                .await?;
            dropped = total;
        }
        // Flush one authoritative final sample after the workload has stopped changing.
        let work = work.lock().await;
        let (rss_kb, cpu_ms, threads) = process_stats();
        let elapsed = previous.elapsed().as_secs_f64().max(0.001);
        let sample = MetricSample {
            run_id: run.id.clone(),
            timestamp_ms: now_ms(),
            latest_latency_us: work.latest_latency_us,
            exchanges_total: work.exchanges_total,
            trips_total: work.trips_total,
            exchanges_per_second: work.exchanges_total.saturating_sub(previous_exchanges) as f64
                / elapsed,
            rss_kb,
            cpu_ms,
            threads,
            cpu_percent: cpu_ms.saturating_sub(previous_cpu) as f64 / (elapsed * 10.0),
            modules: module_metrics(&supervisor, &work.health, &work.restarts),
            latency_window: BatchWindow::from_values(&work.latencies),
            routing: Some(counters.snapshot()),
        };
        drop(work);
        record_sample(&state.data_dir, &state.history, sample.clone()).await?;
        state.stream.publish("sample", sample).await?;
        Ok(())
    });
    Collector {
        stop: Some(stop),
        task: Some(task),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::{client::IntoClientRequest, Message as ClientMessage};

    fn state(data_dir: PathBuf) -> AppState {
        AppState {
            wasm_dir: PathBuf::new(),
            data_dir,
            current: Arc::new(Mutex::new(None)),
            control: Arc::new(Mutex::new(None)),
            sampling: Arc::new(Mutex::new(None)),
            history: Arc::new(Mutex::new(History::default())),
            stream: Arc::new(StreamHub::new()),
        }
    }

    fn run() -> RunRecord {
        RunRecord {
            id: "previous-run".into(),
            status: "running".into(),
            config: RunConfig {
                sample_interval_ms: 50,
                ..Default::default()
            },
            started_at_ms: now_ms(),
            stopped_at_ms: None,
            error: None,
        }
    }

    #[tokio::test]
    async fn websocket_bootstrap_updates_and_resync_are_sequenced() {
        let data = crate::tests::TestData::new().await;
        let state = state(data.0.clone());
        let record = run();
        *state.current.lock().await = Some(record.clone());
        push_run(&state.history, record).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let app = Router::new()
            .route("/api/ws", get(websocket))
            .with_state(state.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut request = format!("ws://{address}/api/ws")
            .into_client_request()
            .unwrap();
        request
            .headers_mut()
            .insert(header::ORIGIN, format!("http://{address}").parse().unwrap());
        let (mut client, _) = tokio_tungstenite::connect_async(request).await.unwrap();
        async fn frame<S>(client: &mut tokio_tungstenite::WebSocketStream<S>) -> serde_json::Value
        where
            S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
        {
            loop {
                let message = tokio::time::timeout(Duration::from_secs(2), client.next())
                    .await
                    .unwrap()
                    .unwrap()
                    .unwrap();
                if let ClientMessage::Text(text) = message {
                    return serde_json::from_str(&text).unwrap();
                }
            }
        }
        let first = frame(&mut client).await;
        assert_eq!(first["type"], "snapshot");
        assert_eq!(first["data"]["current_run"]["id"], "previous-run");
        let sample = crate::tests::telemetry_sample(now_ms(), 2);
        record_sample(&state.data_dir, &state.history, sample.clone())
            .await
            .unwrap();
        state.stream.publish("sample", sample).await.unwrap();
        let update = frame(&mut client).await;
        assert_eq!(update["type"], "sample");
        assert!(update["sequence"].as_u64().unwrap() > first["sequence"].as_u64().unwrap());
        client
            .send(ClientMessage::Text("resync".into()))
            .await
            .unwrap();
        let resync = frame(&mut client).await;
        assert_eq!(resync["type"], "snapshot");
        assert_eq!(resync["sequence"], update["sequence"]);
        assert_eq!(resync["data"]["samples"].as_array().unwrap().len(), 1);
        client.close(None).await.unwrap();
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    async fn collector_samples_while_workload_is_waiting_and_finishes_once() {
        let data = crate::tests::TestData::new().await;
        let state = state(data.0.clone());
        let supervisor = Arc::new(Supervisor::new(
            Sandbox::new(SandboxConfig::default()).unwrap(),
        ));
        let work = Arc::new(Mutex::new(WorkMetrics::default()));
        let collector = collect(state.clone(), run(), supervisor.clone(), work).await;
        // Represents an exchange/recovery awaiting guest responses without updating workload counters.
        tokio::time::sleep(Duration::from_millis(280)).await;
        let before = state.history.lock().await.telemetry.samples.len();
        assert!(
            before >= 4,
            "independent sampler only produced {before} samples"
        );
        collector.finish().await.unwrap();
        let finished = state.history.lock().await.telemetry.samples.len();
        assert_eq!(finished, before + 1);
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(state.history.lock().await.telemetry.samples.len(), finished);
        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn collector_applies_live_sampling_changes() {
        let data = crate::tests::TestData::new().await;
        let state = state(data.0.clone());
        let supervisor = Arc::new(Supervisor::new(
            Sandbox::new(SandboxConfig::default()).unwrap(),
        ));
        let work = Arc::new(Mutex::new(WorkMetrics::default()));
        let mut record = run();
        record.config.sample_interval_ms = 10_000;
        let collector = collect(state.clone(), record, supervisor.clone(), work).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let before = state.history.lock().await.telemetry.samples.len();
        assert_eq!(before, 1, "only the immediate first tick at 10 s sampling");
        state
            .sampling
            .lock()
            .await
            .as_ref()
            .unwrap()
            .send(SamplingRates {
                sample_interval_ms: 50,
                traffic_batch_ms: 200,
            })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(330)).await;
        let after = state.history.lock().await.telemetry.samples.len();
        assert!(
            after >= before + 4,
            "retuned sampler only produced {after} samples"
        );
        collector.finish().await.unwrap();
        supervisor.shutdown().await;
    }

    #[tokio::test]
    async fn sampling_endpoint_validates_and_requires_active_run() {
        let data = crate::tests::TestData::new().await;
        let state = state(data.0.clone());
        let invalid = update_sampling(
            State(state.clone()),
            Json(SamplingRates {
                sample_interval_ms: 49,
                traffic_batch_ms: 50,
            }),
        )
        .await
        .err()
        .unwrap();
        assert_eq!(invalid.status, StatusCode::BAD_REQUEST);
        let valid = SamplingRates {
            sample_interval_ms: 250,
            traffic_batch_ms: 100,
        };
        let idle = update_sampling(State(state.clone()), Json(valid))
            .await
            .err()
            .unwrap();
        assert_eq!(idle.status, StatusCode::CONFLICT);
        let record = run();
        *state.current.lock().await = Some(record.clone());
        push_run(&state.history, record).await;
        let (sender, receiver) = tokio::sync::watch::channel(valid);
        *state.sampling.lock().await = Some(sender);
        let updated = update_sampling(State(state.clone()), Json(valid))
            .await
            .ok()
            .unwrap();
        assert_eq!(updated.0.config.sample_interval_ms, 250);
        assert_eq!(updated.0.config.traffic_batch_ms, 100);
        assert_eq!(*receiver.borrow(), valid);
        assert_eq!(
            state
                .history
                .lock()
                .await
                .runs
                .back()
                .unwrap()
                .config
                .traffic_batch_ms,
            100
        );
    }

    #[tokio::test]
    async fn history_is_bounded_and_legacy_samples_default_new_fields() {
        let data = crate::tests::TestData::new().await;
        let state = state(data.0.clone());
        push_run(&state.history, run()).await;
        for timestamp in 1..=5 {
            record_sample(
                &state.data_dir,
                &state.history,
                crate::tests::telemetry_sample(timestamp, 2),
            )
            .await
            .unwrap();
        }
        let selected = selected_samples(
            &state,
            "previous-run",
            &HistoryQuery {
                limit: Some(2),
                ..Default::default()
            },
        )
        .await
        .ok()
        .unwrap();
        assert_eq!(selected.retained_samples, 5);
        assert!(selected.limited);
        assert_eq!(selected.samples[0].timestamp_ms, 4);
        assert!(selected_samples(
            &state,
            "previous-run",
            &HistoryQuery {
                limit: Some(10_001),
                ..Default::default()
            }
        )
        .await
        .is_err());
        let mut value = serde_json::to_value(&selected.samples[0]).unwrap();
        value.as_object_mut().unwrap().remove("routing");
        value.as_object_mut().unwrap().remove("latency_window");
        let legacy: MetricSample = serde_json::from_value(value).unwrap();
        assert!(legacy.latency_window.is_none());
        assert!(legacy.routing.is_none());
    }

    #[tokio::test]
    async fn broadcast_reports_lag_and_keeps_recent_frames() {
        let hub = StreamHub::new();
        let mut receiver = hub.inner.lock().await.sender.subscribe();
        for value in 0..200 {
            hub.publish("batch", value).await.unwrap();
        }
        assert!(matches!(
            receiver.recv().await,
            Err(broadcast::error::RecvError::Lagged(_))
        ));
        let encoded = receiver.recv().await.unwrap();
        let value: serde_json::Value = serde_json::from_str(&encoded).unwrap();
        assert!(value["sequence"].as_u64().unwrap() > 1);
    }

    #[test]
    fn origin_must_match_dashboard_authority() {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, "localhost:8080".parse().unwrap());
        assert!(!same_origin(&headers));
        headers.insert(header::ORIGIN, "http://evil.example".parse().unwrap());
        assert!(!same_origin(&headers));
        headers.insert(header::ORIGIN, "http://localhost:8080".parse().unwrap());
        assert!(same_origin(&headers));
    }

    #[test]
    fn percentiles_use_real_batch_values_and_csv_neutralizes_formulas() {
        let values = VecDeque::from([10, 20, 100, 30]);
        let window = BatchWindow::from_values(&values).unwrap();
        assert_eq!(window.count, 4);
        assert_eq!(window.p50_us, 20);
        assert_eq!(window.p99_us, 100);
        assert!(BatchWindow::from_values(&VecDeque::new()).is_none());
        assert_eq!(csv_cell("=formula"), "\"'=formula\"");
    }
}
