use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::router::{Envelope, HOST_ID};
use crate::supervisor::{Supervisor, SupervisorError};

pub const DEFAULT_MODULE_COUNT: usize = 3;
pub const MIN_MODULE_COUNT: usize = 2;
pub const MAX_MODULE_COUNT: usize = 16;
const SIGNAL_WAIT_SLICE: Duration = Duration::from_millis(100);

static TRIP_COUNTER: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Error)]
pub enum SignalError {
    #[error("module count must be between {MIN_MODULE_COUNT} and {MAX_MODULE_COUNT}")]
    InvalidModuleCount,
    #[error("signal module ids must be non-empty and unique")]
    InvalidModuleIds,
    #[error("signal rounds must be greater than zero")]
    InvalidRounds,
    #[error("timed out waiting for signal response `{0}`")]
    Timeout(String),
    #[error("signal response from `{0}` has an unexpected payload")]
    InvalidResponse(String),
    #[error(transparent)]
    Supervisor(#[from] SupervisorError),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

#[derive(Serialize)]
struct ModuleConfig<'a> {
    id: &'a str,
    next: &'a str,
    module_count: usize,
}

#[derive(Serialize)]
struct StartSignal<'a> {
    trip: u64,
    payload: &'a [u8],
}

#[derive(Deserialize)]
struct CompletedTrip {
    origin: String,
    trip: u64,
    payload: Vec<u8>,
}

pub fn module_ids(count: usize) -> Result<Vec<String>, SignalError> {
    if !(MIN_MODULE_COUNT..=MAX_MODULE_COUNT).contains(&count) {
        return Err(SignalError::InvalidModuleCount);
    }
    Ok((1..=count).map(|index| format!("signal-{index}")).collect())
}

fn validate_module_ids(module_ids: &[String]) -> Result<(), SignalError> {
    let unique: HashSet<_> = module_ids.iter().collect();
    if !(MIN_MODULE_COUNT..=MAX_MODULE_COUNT).contains(&module_ids.len())
        || unique.len() != module_ids.len()
        || module_ids.iter().any(String::is_empty)
    {
        return Err(SignalError::InvalidModuleIds);
    }
    Ok(())
}

pub async fn configure_ring(
    supervisor: &Supervisor,
    module_ids: &[String],
    timeout: Duration,
) -> Result<(), SignalError> {
    validate_module_ids(module_ids)?;
    for (index, id) in module_ids.iter().enumerate() {
        let next = &module_ids[(index + 1) % module_ids.len()];
        let payload = serde_json::to_vec(&ModuleConfig {
            id,
            next,
            module_count: module_ids.len(),
        })?;
        supervisor
            .send_to_module(id, Envelope::new(HOST_ID, id, "configure", payload))
            .await?;
        wait_for_message(supervisor, id, "configured", timeout).await?;
    }
    Ok(())
}

pub async fn exchange(
    supervisor: &Supervisor,
    module_ids: &[String],
    rounds: u32,
    payload: &[u8],
    timeout: Duration,
) -> Result<Duration, SignalError> {
    validate_module_ids(module_ids)?;
    if rounds == 0 {
        return Err(SignalError::InvalidRounds);
    }
    let started = tokio::time::Instant::now();
    let per_trip_timeout = timeout.saturating_mul(
        u32::try_from(module_ids.len())
            .unwrap_or(u32::MAX)
            .saturating_mul(2)
            .saturating_add(2),
    );

    for _ in 0..rounds {
        let trip = TRIP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let start_payload = serde_json::to_vec(&StartSignal { trip, payload })?;
        for id in module_ids {
            supervisor
                .send_to_module(
                    id,
                    Envelope::new(HOST_ID, id, "start", start_payload.clone()),
                )
                .await?;
        }

        let deadline = tokio::time::Instant::now() + per_trip_timeout;
        let mut completed = HashSet::with_capacity(module_ids.len());
        while completed.len() < module_ids.len() {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(SignalError::Timeout(format!(
                    "trip {trip} ({}/{})",
                    completed.len(),
                    module_ids.len()
                )));
            }
            let Some(message) = supervisor.recv_host(remaining.min(SIGNAL_WAIT_SLICE)).await else {
                continue;
            };
            if message.kind != "trip_complete" {
                continue;
            }
            let response: CompletedTrip = serde_json::from_slice(&message.payload)?;
            if response.trip != trip {
                continue;
            }
            if message.from != response.origin
                || !module_ids.iter().any(|id| id == &response.origin)
                || !completed.insert(response.origin.clone())
                || response.payload != payload
            {
                return Err(SignalError::InvalidResponse(response.origin));
            }
        }
    }
    Ok(started.elapsed())
}

async fn wait_for_message(
    supervisor: &Supervisor,
    module_id: &str,
    kind: &str,
    timeout: Duration,
) -> Result<Envelope, SignalError> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(SignalError::Timeout(format!("{kind} from {module_id}")));
        }
        if let Some(message) = supervisor.recv_host(remaining.min(SIGNAL_WAIT_SLICE)).await {
            if message.from == module_id && message.kind == kind {
                return Ok(message);
            }
        }

        let running = supervisor.list_modules().into_iter().any(|module| {
            module.id == module_id && module.state == crate::supervisor::ModuleState::Running
        });
        if !running {
            return Err(SignalError::Timeout(format!("{kind} from {module_id}")));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn module_count_bounds_and_ids_are_consistent() {
        assert!(matches!(
            module_ids(1),
            Err(SignalError::InvalidModuleCount)
        ));
        assert!(matches!(
            module_ids(MAX_MODULE_COUNT + 1),
            Err(SignalError::InvalidModuleCount)
        ));
        let ids = module_ids(DEFAULT_MODULE_COUNT).unwrap();
        assert_eq!(ids, ["signal-1", "signal-2", "signal-3"]);
        validate_module_ids(&ids).unwrap();
        assert!(matches!(
            validate_module_ids(&["same".into(), "same".into()]),
            Err(SignalError::InvalidModuleIds)
        ));
    }
}
