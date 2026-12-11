//! Async message routing between the host and module inboxes.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::mpsc::{self, error::TrySendError};

/// Identifier used for the host's own endpoint.
pub const HOST_ID: &str = "host";
pub(crate) const HOST_BUS_ID: &str = "__host_bus";

/// Maximum number of routed envelopes retained in the trace.
const TRACE_LIMIT: usize = 4096;
/// Maximum estimated bytes retained by the trace.
const TRACE_MAX_BYTES: usize = 8 * 1024 * 1024;

static MESSAGE_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Metadata only; an enqueue is not an acknowledgement of guest processing.
#[derive(Debug, Clone, Serialize)]
pub struct RoutingObservation {
    pub message_id: String,
    pub from: String,
    pub to: String,
    pub kind: String,
    pub payload_bytes: usize,
    pub timestamp_ms: u128,
    pub stage: &'static str,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
pub struct RoutingTotals {
    pub accepted: u64,
    pub delivered: u64,
    pub failed: u64,
    pub dropped: u64,
}

#[derive(Default)]
pub struct RoutingCounters {
    accepted: AtomicU64,
    delivered: AtomicU64,
    failed: AtomicU64,
    dropped: AtomicU64,
}

impl RoutingCounters {
    pub fn snapshot(&self) -> RoutingTotals {
        RoutingTotals {
            accepted: self.accepted.load(Ordering::Relaxed),
            delivered: self.delivered.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            dropped: self.dropped.load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone)]
struct Observer {
    sender: mpsc::Sender<RoutingObservation>,
    counters: Arc<RoutingCounters>,
}

/// A routed message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope {
    pub message_id: String,
    pub from: String,
    pub to: String,
    pub kind: String,
    pub payload: Vec<u8>,
}

impl Envelope {
    pub fn new(
        from: impl Into<String>,
        to: impl Into<String>,
        kind: impl Into<String>,
        payload: impl Into<Vec<u8>>,
    ) -> Self {
        Self {
            message_id: format!("msg-{}", MESSAGE_COUNTER.fetch_add(1, Ordering::Relaxed)),
            from: from.into(),
            to: to.into(),
            kind: kind.into(),
            payload: payload.into(),
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum RouterError {
    #[error("unknown recipient `{0}`")]
    UnknownRecipient(String),
    #[error("inbox of `{0}` is full")]
    ChannelFull(String),
    #[error("inbox of `{0}` is closed")]
    ChannelClosed(String),
    #[error("endpoint `{0}` is already registered")]
    DuplicateEndpoint(String),
}

#[derive(Default)]
struct Trace {
    enabled: bool,
    bytes: usize,
    messages: VecDeque<Envelope>,
}

/// Thread-safe registry mapping module ids to bounded inbox senders.
#[derive(Clone, Default)]
pub struct Router {
    endpoints: Arc<RwLock<HashMap<String, mpsc::Sender<Envelope>>>>,
    trace: Arc<Mutex<Trace>>,
    observer: Arc<RwLock<Option<Observer>>>,
}

impl Router {
    pub fn new() -> Self {
        Self::default()
    }

    /// Installs a bounded best-effort observer, independently of payload tracing.
    pub fn observe(
        &self,
        capacity: usize,
    ) -> (mpsc::Receiver<RoutingObservation>, Arc<RoutingCounters>) {
        let (sender, receiver) = mpsc::channel(capacity.max(1));
        let counters = Arc::new(RoutingCounters::default());
        *self.observer.write().unwrap() = Some(Observer {
            sender,
            counters: counters.clone(),
        });
        (receiver, counters)
    }

    pub fn stop_observing(&self) {
        self.observer.write().unwrap().take();
    }

    fn observation(&self, envelope: &Envelope) -> Option<(Observer, RoutingObservation)> {
        let observer = self.observer.read().unwrap().clone()?;
        Some((
            observer,
            RoutingObservation {
                message_id: envelope.message_id.clone(),
                from: envelope.from.clone(),
                to: envelope.to.clone(),
                kind: envelope.kind.clone(),
                payload_bytes: envelope.payload.len(),
                timestamp_ms: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis(),
                stage: "",
                error: None,
            },
        ))
    }

    fn emit(
        observation: Option<(Observer, RoutingObservation)>,
        stage: &'static str,
        error: Option<&RouterError>,
    ) {
        let Some((observer, mut observation)) = observation else {
            return;
        };
        observation.stage = if error.is_some() { "failed" } else { stage };
        observation.error = error.map(ToString::to_string);
        let counter = match observation.stage {
            "accepted" => &observer.counters.accepted,
            "delivered" => &observer.counters.delivered,
            _ => &observer.counters.failed,
        };
        counter.fetch_add(1, Ordering::Relaxed);
        if observer.sender.try_send(observation).is_err() {
            observer.counters.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Enables or disables in-memory message tracing. Tracing is disabled by default.
    /// Disabling it immediately drops all retained envelopes.
    pub fn set_trace_enabled(&self, enabled: bool) {
        let mut trace = self.trace.lock().unwrap();
        trace.enabled = enabled;
        if !enabled {
            trace.bytes = 0;
            trace.messages = VecDeque::new();
        }
    }

    pub fn trace_enabled(&self) -> bool {
        self.trace.lock().unwrap().enabled
    }

    /// Registers an endpoint and returns the receiving half of its inbox.
    pub fn register(
        &self,
        id: &str,
        capacity: usize,
    ) -> Result<mpsc::Receiver<Envelope>, RouterError> {
        let mut endpoints = self.endpoints.write().unwrap();
        if endpoints.contains_key(id) {
            return Err(RouterError::DuplicateEndpoint(id.to_string()));
        }
        let (tx, rx) = mpsc::channel(capacity.max(1));
        endpoints.insert(id.to_string(), tx);
        log!("[ROUTER] registered endpoint {id}");
        Ok(rx)
    }

    pub fn unregister(&self, id: &str) -> bool {
        let removed = self.endpoints.write().unwrap().remove(id).is_some();
        if removed {
            log!("[ROUTER] unregistered endpoint {id}");
        }
        removed
    }

    pub fn is_registered(&self, id: &str) -> bool {
        self.endpoints.read().unwrap().contains_key(id)
    }

    /// Non-blocking delivery; never panics and never waits on a full inbox.
    pub fn route(&self, envelope: Envelope) -> Result<(), RouterError> {
        let observation = self.observation(&envelope);
        let sender = self.endpoints.read().unwrap().get(&envelope.to).cloned();
        let Some(sender) = sender else {
            let error = RouterError::UnknownRecipient(envelope.to);
            Self::emit(observation, "delivered", Some(&error));
            return Err(error);
        };
        let to = envelope.to.clone();
        let from = envelope.from.clone();
        let kind = envelope.kind.clone();
        let payload_len = envelope.payload.len();
        let traced = {
            let trace = self.trace.lock().unwrap();
            (trace.enabled && envelope_retained_bytes(&envelope) <= TRACE_MAX_BYTES)
                .then(|| envelope.clone())
        };
        let result = match sender.try_send(envelope) {
            Ok(()) => {
                log!(
                    "[ROUTER] {} -> {} kind={} bytes={}",
                    from,
                    to,
                    kind,
                    payload_len
                );
                if let Some(traced) = traced {
                    self.push_trace(traced);
                }
                Ok(())
            }
            Err(TrySendError::Full(_)) => Err(RouterError::ChannelFull(to)),
            Err(TrySendError::Closed(_)) => Err(RouterError::ChannelClosed(to)),
        };
        Self::emit(observation, "delivered", result.as_ref().err());
        result
    }

    /// Sends a guest-originated message to the host bus for forwarding.
    pub fn route_guest(&self, envelope: Envelope) -> Result<(), RouterError> {
        if envelope.to == HOST_ID {
            return self.route(envelope);
        }

        let observation = self.observation(&envelope);
        let endpoints = self.endpoints.read().unwrap();
        if !endpoints.contains_key(&envelope.to) {
            let error = RouterError::UnknownRecipient(envelope.to);
            Self::emit(observation, "accepted", Some(&error));
            return Err(error);
        }
        let Some(sender) = endpoints.get(HOST_BUS_ID).cloned() else {
            let error = RouterError::UnknownRecipient(HOST_BUS_ID.to_string());
            Self::emit(observation, "accepted", Some(&error));
            return Err(error);
        };
        drop(endpoints);
        let target = envelope.to.clone();
        let result = match sender.try_send(envelope) {
            Ok(()) => {
                log!("[BUS] guest event accepted for host forwarding to {target}");
                Ok(())
            }
            Err(TrySendError::Full(_)) => Err(RouterError::ChannelFull(HOST_BUS_ID.to_string())),
            Err(TrySendError::Closed(_)) => {
                Err(RouterError::ChannelClosed(HOST_BUS_ID.to_string()))
            }
        };
        Self::emit(observation, "accepted", result.as_ref().err());
        result
    }

    /// Recent successfully routed envelopes; empty while tracing is disabled.
    pub fn trace(&self) -> Vec<Envelope> {
        self.trace
            .lock()
            .unwrap()
            .messages
            .iter()
            .cloned()
            .collect()
    }

    fn push_trace(&self, envelope: Envelope) {
        let bytes = envelope_retained_bytes(&envelope);
        if bytes > TRACE_MAX_BYTES {
            return;
        }

        let mut trace = self.trace.lock().unwrap();
        if !trace.enabled {
            return;
        }
        while trace.messages.len() >= TRACE_LIMIT
            || trace.bytes.saturating_add(bytes) > TRACE_MAX_BYTES
        {
            let Some(removed) = trace.messages.pop_front() else {
                break;
            };
            trace.bytes = trace
                .bytes
                .saturating_sub(envelope_retained_bytes(&removed));
        }
        trace.bytes += bytes;
        trace.messages.push_back(envelope);
    }
}

fn envelope_retained_bytes(envelope: &Envelope) -> usize {
    std::mem::size_of::<Envelope>()
        + envelope.message_id.len()
        + envelope.from.len()
        + envelope.to.len()
        + envelope.kind.len()
        + envelope.payload.len()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn observes_bus_acceptance_delivery_and_failure_without_payload_trace() {
        let router = Router::new();
        let (mut observations, counters) = router.observe(8);
        let mut bus = router.register(HOST_BUS_ID, 1).unwrap();
        let mut destination = router.register("b", 1).unwrap();
        let message = Envelope::new("a", "b", "signal", vec![1; 64]);
        let id = message.message_id.clone();
        router.route_guest(message).unwrap();
        let accepted = observations.recv().await.unwrap();
        assert_eq!(accepted.stage, "accepted");
        assert_eq!(accepted.payload_bytes, 64);
        router.route(bus.recv().await.unwrap()).unwrap();
        let delivered = observations.recv().await.unwrap();
        assert_eq!(delivered.message_id, id);
        assert_eq!(delivered.stage, "delivered");
        assert_eq!(destination.recv().await.unwrap().payload.len(), 64);
        assert!(router
            .route(Envelope::new("a", "missing", "signal", vec![]))
            .is_err());
        let failure = observations.recv().await.unwrap();
        assert_eq!(failure.stage, "failed");
        assert!(failure.error.unwrap().contains("unknown recipient"));
        let totals = counters.snapshot();
        assert_eq!(
            (
                totals.accepted,
                totals.delivered,
                totals.failed,
                totals.dropped
            ),
            (1, 1, 1, 0)
        );
        assert!(router.trace().is_empty());
    }

    #[tokio::test]
    async fn observer_overflow_never_blocks_or_changes_delivery() {
        let router = Router::new();
        let (_observations, counters) = router.observe(1);
        let mut inbox = router.register("b", 1).unwrap();
        for _ in 0..100 {
            router
                .route(Envelope::new("a", "b", "signal", vec![]))
                .unwrap();
            inbox.recv().await.unwrap();
        }
        let totals = counters.snapshot();
        assert_eq!((totals.delivered, totals.dropped), (100, 99));
        router.stop_observing();
        router
            .route(Envelope::new("a", "b", "signal", vec![]))
            .unwrap();
        assert_eq!(counters.snapshot().delivered, 100);
    }

    #[tokio::test]
    async fn observes_full_and_closed_inboxes_as_failures() {
        let router = Router::new();
        let (mut observations, _) = router.observe(4);
        let inbox = router.register("b", 1).unwrap();
        router
            .route(Envelope::new("a", "b", "signal", vec![]))
            .unwrap();
        assert!(router
            .route(Envelope::new("a", "b", "signal", vec![]))
            .is_err());
        drop(inbox);
        assert!(router
            .route(Envelope::new("a", "b", "signal", vec![]))
            .is_err());
        assert_eq!(observations.recv().await.unwrap().stage, "delivered");
        assert!(observations
            .recv()
            .await
            .unwrap()
            .error
            .unwrap()
            .contains("full"));
        assert!(observations
            .recv()
            .await
            .unwrap()
            .error
            .unwrap()
            .contains("closed"));
    }

    #[tokio::test]
    async fn routes_between_two_endpoints() {
        let router = Router::new();
        router.set_trace_enabled(true);
        let mut a = router.register("a", 4).unwrap();
        let mut b = router.register("b", 4).unwrap();

        router
            .route(Envelope::new("a", "b", "hello", b"x".to_vec()))
            .unwrap();
        router
            .route(Envelope::new("b", "a", "reply", b"y".to_vec()))
            .unwrap();

        let got_b = b.recv().await.unwrap();
        assert_eq!((got_b.from.as_str(), got_b.kind.as_str()), ("a", "hello"));
        assert_eq!(got_b.payload, b"x");
        let got_a = a.recv().await.unwrap();
        assert_eq!((got_a.from.as_str(), got_a.kind.as_str()), ("b", "reply"));
        assert_eq!(router.trace().len(), 2);
    }

    #[tokio::test]
    async fn tracing_is_disabled_by_default_without_affecting_delivery() {
        let router = Router::new();
        let mut receiver = router.register("b", 1).unwrap();

        router
            .route(Envelope::new("a", "b", "hello", b"x".to_vec()))
            .unwrap();

        assert_eq!(receiver.recv().await.unwrap().payload, b"x");
        assert!(router.trace().is_empty());
        assert!(!router.trace_enabled());
    }

    #[tokio::test]
    async fn enabled_trace_evicts_old_messages_to_stay_within_byte_budget() {
        let router = Router::new();
        router.set_trace_enabled(true);
        let mut receiver = router.register("b", 1).unwrap();
        let payload_len = TRACE_MAX_BYTES / 8 - 1024;

        for value in 0..10u8 {
            router
                .route(Envelope::new("a", "b", "data", vec![value; payload_len]))
                .unwrap();
            receiver.recv().await.unwrap();
        }

        let trace = router.trace.lock().unwrap();
        assert!(trace.bytes <= TRACE_MAX_BYTES);
        assert_eq!(trace.messages.len(), 8);
        assert_eq!(trace.messages.front().unwrap().payload[0], 2);
        assert_eq!(trace.messages.back().unwrap().payload[0], 9);
    }

    #[tokio::test]
    async fn disabling_tracing_releases_retained_messages() {
        let router = Router::new();
        router.set_trace_enabled(true);
        let mut receiver = router.register("b", 1).unwrap();
        router
            .route(Envelope::new("a", "b", "hello", b"x".to_vec()))
            .unwrap();
        receiver.recv().await.unwrap();
        assert_eq!(router.trace().len(), 1);

        router.set_trace_enabled(false);

        assert!(router.trace().is_empty());
        assert!(!router.trace_enabled());
        assert_eq!(router.trace.lock().unwrap().bytes, 0);
    }

    #[tokio::test]
    async fn guest_messages_are_forwarded_through_the_host_bus() {
        let router = Router::new();
        let mut bus = router.register(HOST_BUS_ID, 4).unwrap();
        let mut destination = router.register("pong", 4).unwrap();
        let message = Envelope::new("ping", "pong", "ping", b"event".to_vec());

        router.route_guest(message.clone()).unwrap();
        let queued = bus.recv().await.unwrap();
        assert_eq!(queued, message);
        assert!(destination.try_recv().is_err());

        router.route(queued).unwrap();
        assert_eq!(destination.recv().await.unwrap(), message);
    }

    #[test]
    fn duplicate_registration_is_rejected() {
        let router = Router::new();
        let _rx = router.register("a", 1).unwrap();
        assert_eq!(
            router.register("a", 1).unwrap_err(),
            RouterError::DuplicateEndpoint("a".into())
        );
    }

    #[test]
    fn unknown_recipient_errors() {
        let router = Router::new();
        let err = router
            .route(Envelope::new("a", "nobody", "k", vec![]))
            .unwrap_err();
        assert_eq!(err, RouterError::UnknownRecipient("nobody".into()));
    }

    #[test]
    fn closed_receiver_errors() {
        let router = Router::new();
        let rx = router.register("a", 1).unwrap();
        drop(rx);
        let err = router
            .route(Envelope::new("x", "a", "k", vec![]))
            .unwrap_err();
        assert_eq!(err, RouterError::ChannelClosed("a".into()));
    }

    #[test]
    fn full_channel_errors_and_unregister_removes() {
        let router = Router::new();
        let _rx = router.register("a", 1).unwrap();
        router.route(Envelope::new("x", "a", "k", vec![])).unwrap();
        let err = router
            .route(Envelope::new("x", "a", "k", vec![]))
            .unwrap_err();
        assert_eq!(err, RouterError::ChannelFull("a".into()));
        assert!(router.unregister("a"));
        assert!(!router.is_registered("a"));
    }
}
