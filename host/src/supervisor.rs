//! Module lifecycle: spawn, message, graceful stop and preemptive kill.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use thiserror::Error;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use wasmtime::Module;

use crate::router::{Envelope, Router, RouterError, HOST_BUS_ID, HOST_ID};
use crate::sandbox::{ModuleControl, Sandbox};

const INBOX_CAPACITY: usize = 64;

#[derive(Debug, Error)]
pub enum SupervisorError {
    #[error("module `{0}` is already running")]
    DuplicateModule(String),
    #[error("unknown module `{0}`")]
    UnknownModule(String),
    #[error("module `{0}` is not running")]
    NotRunning(String),
    #[error("module `{0}` did not stop within {1:?}")]
    StopTimeout(String, Duration),
    #[error("failed to load module `{id}`: {reason}")]
    Load { id: String, reason: String },
    #[error(transparent)]
    Router(#[from] RouterError),
}

pub type Result<T> = std::result::Result<T, SupervisorError>;

#[derive(Debug, Clone)]
pub enum ModuleSource {
    Path(PathBuf),
    Bytes(Vec<u8>),
    Compiled { module: Module, wasm_bytes: u64 },
}

#[derive(Debug, Clone)]
pub struct ModuleSpec {
    pub id: String,
    pub source: ModuleSource,
}

impl ModuleSpec {
    pub fn from_path(id: impl Into<String>, path: impl Into<PathBuf>) -> Self {
        Self {
            id: id.into(),
            source: ModuleSource::Path(path.into()),
        }
    }

    pub fn from_bytes(id: impl Into<String>, bytes: impl Into<Vec<u8>>) -> Self {
        Self {
            id: id.into(),
            source: ModuleSource::Bytes(bytes.into()),
        }
    }

    /// Creates a spec from a module already compiled by the target sandbox.
    pub fn from_compiled(id: impl Into<String>, module: Module, wasm_bytes: u64) -> Self {
        Self {
            id: id.into(),
            source: ModuleSource::Compiled { module, wasm_bytes },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModuleState {
    Running,
    Stopped,
    Killed,
    Faulted,
}

#[derive(Debug, Clone)]
pub struct ModuleInfo {
    pub id: String,
    pub state: ModuleState,
}

#[derive(Debug, Clone)]
pub struct ModuleStatus {
    pub id: String,
    pub state: ModuleState,
    pub messages_received: u64,
    pub messages_sent: u64,
    /// Wall-clock microseconds spent executing guest code.
    pub busy_micros: u64,
    pub memory_bytes: u64,
    pub peak_memory_bytes: u64,
    pub wasm_bytes: u64,
}

struct Shared {
    state: Mutex<ModuleState>,
    received: AtomicU64,
    wasm_bytes: u64,
    control: Arc<ModuleControl>,
}

impl Shared {
    fn state(&self) -> ModuleState {
        *self.state.lock().unwrap()
    }

    fn set_state(&self, state: ModuleState) {
        *self.state.lock().unwrap() = state;
    }
}

struct ModuleEntry {
    shared: Arc<Shared>,
    stop_tx: Option<oneshot::Sender<()>>,
    handle: Option<JoinHandle<()>>,
}

pub struct Supervisor {
    sandbox: Arc<Sandbox>,
    router: Router,
    bus_task: JoinHandle<()>,
    modules: Mutex<HashMap<String, ModuleEntry>>,
    host_inbox: tokio::sync::Mutex<mpsc::Receiver<Envelope>>,
}

impl Supervisor {
    pub fn new(sandbox: Arc<Sandbox>) -> Self {
        let router = Router::new();
        let host_inbox = router
            .register(HOST_ID, 1024)
            .expect("fresh router has no endpoints");
        let mut bus_inbox = router
            .register(HOST_BUS_ID, 1024)
            .expect("fresh router has no endpoints");
        let bus_router = router.clone();
        let bus_task = tokio::spawn(async move {
            while let Some(envelope) = bus_inbox.recv().await {
                if let Err(error) = bus_router.route(envelope) {
                    log!("[BUS] forwarding failed: {error}");
                }
            }
        });
        Self {
            sandbox,
            router,
            bus_task,
            modules: Mutex::new(HashMap::new()),
            host_inbox: tokio::sync::Mutex::new(host_inbox),
        }
    }

    pub fn router(&self) -> &Router {
        &self.router
    }

    /// Enables or disables in-memory message tracing for this supervisor.
    pub fn set_trace_enabled(&self, enabled: bool) {
        self.router.set_trace_enabled(enabled);
    }

    /// Waits for the next message addressed to the host.
    pub async fn recv_host(&self, timeout: Duration) -> Option<Envelope> {
        let mut inbox = self.host_inbox.lock().await;
        tokio::time::timeout(timeout, inbox.recv())
            .await
            .ok()
            .flatten()
    }

    pub async fn spawn_module(&self, spec: ModuleSpec) -> Result<ModuleInfo> {
        let id = spec.id.clone();
        let load_err = |e: &dyn std::fmt::Display| SupervisorError::Load {
            id: id.clone(),
            reason: format!("{e:#}"),
        };

        if self.is_running(&id) {
            return Err(SupervisorError::DuplicateModule(id));
        }

        let (module, wasm_bytes) = match spec.source {
            ModuleSource::Bytes(bytes) => {
                let module = self
                    .sandbox
                    .compile(&bytes)
                    .map_err(|e| load_err(&format!("{e:#}")))?;
                (module, bytes.len() as u64)
            }
            ModuleSource::Path(path) => {
                let bytes = tokio::fs::read(&path)
                    .await
                    .map_err(|e| load_err(&format!("{}: {e}", path.display())))?;
                let module = self
                    .sandbox
                    .compile(&bytes)
                    .map_err(|e| load_err(&format!("{e:#}")))?;
                (module, bytes.len() as u64)
            }
            ModuleSource::Compiled { module, wasm_bytes } => (module, wasm_bytes),
        };

        let control = Arc::new(ModuleControl::default());
        let guest = self
            .sandbox
            .instantiate(&id, &module, self.router.clone(), control.clone())
            .await
            .map_err(|e| load_err(&format!("{e:#}")))?;

        let shared = Arc::new(Shared {
            state: Mutex::new(ModuleState::Running),
            received: AtomicU64::new(0),
            wasm_bytes,
            control,
        });
        let (stop_tx, stop_rx) = oneshot::channel();

        // Hold the registry lock while registering so concurrent spawns of the
        // same id cannot both succeed.
        let mut modules = self.modules.lock().unwrap();
        if modules
            .get(&id)
            .is_some_and(|m| m.shared.state() == ModuleState::Running)
        {
            return Err(SupervisorError::DuplicateModule(id));
        }
        let inbox = self.router.register(&id, INBOX_CAPACITY)?;
        let handle = tokio::spawn(run_module(
            id.clone(),
            guest,
            inbox,
            stop_rx,
            shared.clone(),
            self.router.clone(),
        ));
        modules.insert(
            id.clone(),
            ModuleEntry {
                shared,
                stop_tx: Some(stop_tx),
                handle: Some(handle),
            },
        );
        log!("[SUPERVISOR] spawned module {id}");
        Ok(ModuleInfo {
            id,
            state: ModuleState::Running,
        })
    }

    pub async fn send_to_module(&self, module_id: &str, envelope: Envelope) -> Result<()> {
        if !self.is_running(module_id) {
            return Err(SupervisorError::UnknownModule(module_id.to_string()));
        }
        let mut envelope = envelope;
        envelope.to = module_id.to_string();
        self.router.route(envelope)?;
        Ok(())
    }

    pub async fn stop_module(&self, module_id: &str, timeout: Duration) -> Result<()> {
        let (stop_tx, mut handle) = {
            let mut modules = self.modules.lock().unwrap();
            let entry = modules
                .get_mut(module_id)
                .ok_or_else(|| SupervisorError::UnknownModule(module_id.to_string()))?;
            if entry.shared.state() != ModuleState::Running {
                return Err(SupervisorError::NotRunning(module_id.to_string()));
            }
            (entry.stop_tx.take(), entry.handle.take())
        };
        let Some(mut join) = handle.take() else {
            return Err(SupervisorError::NotRunning(module_id.to_string()));
        };
        if let Some(tx) = stop_tx {
            let _ = tx.send(());
        }
        log!("[SUPERVISOR] stopping module {module_id}");

        match tokio::time::timeout(timeout, &mut join).await {
            Ok(_) => {
                log!("[SUPERVISOR] module {module_id} stopped");
                Ok(())
            }
            Err(_) => {
                // Keep the handle so the caller can escalate to `kill_module`.
                if let Some(entry) = self.modules.lock().unwrap().get_mut(module_id) {
                    entry.handle = Some(join);
                }
                Err(SupervisorError::StopTimeout(module_id.to_string(), timeout))
            }
        }
    }

    pub async fn kill_module(&self, module_id: &str) -> Result<()> {
        let (shared, handle) = {
            let mut modules = self.modules.lock().unwrap();
            let entry = modules
                .get_mut(module_id)
                .ok_or_else(|| SupervisorError::UnknownModule(module_id.to_string()))?;
            if entry.shared.state() != ModuleState::Running {
                return Err(SupervisorError::NotRunning(module_id.to_string()));
            }
            entry.stop_tx = None;
            (entry.shared.clone(), entry.handle.take())
        };

        // The kill flag traps an in-flight Wasm call at the next epoch tick;
        // aborting cancels the task at its next yield point.
        shared.control.kill.store(true, Ordering::Relaxed);
        if let Some(handle) = handle {
            handle.abort();
            let _ = handle.await;
        }
        self.router.unregister(module_id);
        shared.control.memory_bytes.store(0, Ordering::Relaxed);
        shared.set_state(ModuleState::Killed);
        log!("[SUPERVISOR] killed module {module_id}");
        Ok(())
    }

    /// Cancels every remaining guest and waits for its Wasmtime store to be dropped.
    pub async fn shutdown(&self) {
        let modules = {
            let mut modules = self.modules.lock().unwrap();
            modules
                .iter_mut()
                .filter_map(|(id, entry)| {
                    entry.stop_tx.take();
                    entry.shared.control.kill.store(true, Ordering::Relaxed);
                    entry
                        .handle
                        .take()
                        .map(|handle| (id.clone(), entry.shared.clone(), handle))
                })
                .collect::<Vec<_>>()
        };
        for (id, shared, handle) in modules {
            handle.abort();
            let _ = handle.await;
            self.router.unregister(&id);
            shared.control.memory_bytes.store(0, Ordering::Relaxed);
            if shared.state() == ModuleState::Running {
                shared.set_state(ModuleState::Stopped);
            }
        }
    }

    pub fn list_modules(&self) -> Vec<ModuleStatus> {
        let modules = self.modules.lock().unwrap();
        let mut list: Vec<_> = modules
            .iter()
            .map(|(id, entry)| ModuleStatus {
                id: id.clone(),
                state: entry.shared.state(),
                messages_received: entry.shared.received.load(Ordering::Relaxed),
                messages_sent: entry.shared.control.sent.load(Ordering::Relaxed),
                busy_micros: entry.shared.control.busy_nanos.load(Ordering::Relaxed) / 1000,
                memory_bytes: entry.shared.control.memory_bytes.load(Ordering::Relaxed),
                peak_memory_bytes: entry
                    .shared
                    .control
                    .peak_memory_bytes
                    .load(Ordering::Relaxed),
                wasm_bytes: entry.shared.wasm_bytes,
            })
            .collect();
        list.sort_by(|a, b| a.id.cmp(&b.id));
        list
    }

    fn is_running(&self, id: &str) -> bool {
        self.modules
            .lock()
            .unwrap()
            .get(id)
            .is_some_and(|m| m.shared.state() == ModuleState::Running)
    }
}

impl Drop for Supervisor {
    fn drop(&mut self) {
        self.bus_task.abort();
        let modules = self.modules.get_mut().unwrap();
        for (id, entry) in modules {
            entry.stop_tx.take();
            entry.shared.control.kill.store(true, Ordering::Relaxed);
            if let Some(handle) = entry.handle.take() {
                handle.abort();
            }
            self.router.unregister(id);
            entry
                .shared
                .control
                .memory_bytes
                .store(0, Ordering::Relaxed);
            if entry.shared.state() == ModuleState::Running {
                entry.shared.set_state(ModuleState::Stopped);
            }
        }
    }
}

async fn run_module(
    id: String,
    mut guest: crate::sandbox::GuestInstance,
    mut inbox: mpsc::Receiver<Envelope>,
    mut stop_rx: oneshot::Receiver<()>,
    shared: Arc<Shared>,
    router: Router,
) {
    let final_state = loop {
        tokio::select! {
            biased;
            _ = &mut stop_rx => break ModuleState::Stopped,
            message = inbox.recv() => {
                let Some(envelope) = message else { break ModuleState::Stopped };
                shared.received.fetch_add(1, Ordering::Relaxed);
                match guest.deliver(&envelope).await {
                    Ok(0) => {}
                    Ok(code) => log!("[SANDBOX] module {id} returned status {code}"),
                    Err(err) => {
                        log!("[SANDBOX] module {id} trapped: {err:#}");
                        break ModuleState::Faulted;
                    }
                }
            }
        }
    };
    drop(guest);
    router.unregister(&id);
    shared.control.memory_bytes.store(0, Ordering::Relaxed);
    shared.set_state(final_state);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sandbox::SandboxConfig;
    use crate::test_support::{echo_wat, hang_wat};
    use std::time::Instant;

    fn supervisor() -> Supervisor {
        let sandbox = Sandbox::new(SandboxConfig {
            call_timeout: Duration::from_secs(10),
            ..SandboxConfig::default()
        })
        .unwrap();
        Supervisor::new(sandbox)
    }

    fn state_of(sup: &Supervisor, id: &str) -> ModuleState {
        sup.list_modules()
            .into_iter()
            .find(|m| m.id == id)
            .unwrap()
            .state
    }

    #[tokio::test]
    async fn spawn_send_and_receive() {
        let sup = supervisor();
        let info = sup
            .spawn_module(ModuleSpec::from_bytes("echo", echo_wat()))
            .await
            .unwrap();
        assert_eq!(info.state, ModuleState::Running);

        sup.send_to_module(
            "echo",
            Envelope::new(HOST_ID, "echo", "ping", b"abc".to_vec()),
        )
        .await
        .unwrap();
        let reply = sup.recv_host(Duration::from_secs(2)).await.unwrap();
        assert_eq!(reply.from, "echo");
        assert_eq!(reply.kind, "echo");
        assert_eq!(reply.payload, b"abc");

        let status = &sup.list_modules()[0];
        assert_eq!(status.messages_received, 1);
        assert_eq!(status.messages_sent, 1);
    }

    #[tokio::test]
    async fn guest_to_guest_messages_are_forwarded_by_host_bus() {
        let sup = supervisor();
        let ping = r#"(module
          (import "host" "send_message" (func $send (param i32 i32 i32 i32 i32 i32) (result i32)))
          (memory (export "memory") 1)
          (data (i32.const 0) "pongpingx")
          (global $bump (mut i32) (i32.const 1024))
          (func (export "alloc") (param $len i32) (result i32)
            (local $p i32)
            (local.set $p (global.get $bump))
            (global.set $bump (i32.add (local.get $p) (local.get $len)))
            (local.get $p))
          (func (export "handle_message") (param i32 i32 i32 i32) (result i32)
            (drop (call $send (i32.const 0) (i32.const 4)
              (i32.const 4) (i32.const 4) (i32.const 8) (i32.const 1)))
            (i32.const 0)))"#;
        let pong = r#"(module
          (import "host" "send_message" (func $send (param i32 i32 i32 i32 i32 i32) (result i32)))
          (memory (export "memory") 1)
          (data (i32.const 0) "hostecho")
          (global $bump (mut i32) (i32.const 1024))
          (func (export "alloc") (param $len i32) (result i32)
            (local $p i32)
            (local.set $p (global.get $bump))
            (global.set $bump (i32.add (local.get $p) (local.get $len)))
            (local.get $p))
          (func (export "handle_message") (param $ptr i32) (param $fl i32) (param $kl i32) (param $pl i32) (result i32)
            (drop (call $send (i32.const 0) (i32.const 4)
              (i32.const 4) (i32.const 4)
              (i32.add (local.get $ptr)
                (i32.add (local.get $fl) (local.get $kl)))
              (local.get $pl)))
            (i32.const 0)))"#;
        sup.spawn_module(ModuleSpec::from_bytes("ping", ping))
            .await
            .unwrap();
        sup.spawn_module(ModuleSpec::from_bytes("pong", pong))
            .await
            .unwrap();

        sup.send_to_module("ping", Envelope::new(HOST_ID, "ping", "start", Vec::new()))
            .await
            .unwrap();
        let response = sup.recv_host(Duration::from_secs(2)).await.unwrap();
        assert_eq!(response.from, "pong");
        assert_eq!(response.kind, "echo");
        assert_eq!(response.payload, b"x");
    }

    #[tokio::test]
    async fn duplicate_ids_are_rejected() {
        let sup = supervisor();
        sup.spawn_module(ModuleSpec::from_bytes("echo", echo_wat()))
            .await
            .unwrap();
        let err = sup
            .spawn_module(ModuleSpec::from_bytes("echo", echo_wat()))
            .await
            .unwrap_err();
        assert!(matches!(err, SupervisorError::DuplicateModule(_)), "{err}");
    }

    #[tokio::test]
    async fn stop_is_graceful_and_blocks_new_messages() {
        let sup = supervisor();
        sup.spawn_module(ModuleSpec::from_bytes("echo", echo_wat()))
            .await
            .unwrap();
        sup.stop_module("echo", Duration::from_secs(2))
            .await
            .unwrap();

        assert_eq!(state_of(&sup, "echo"), ModuleState::Stopped);
        assert!(sup
            .send_to_module("echo", Envelope::new(HOST_ID, "echo", "k", vec![]))
            .await
            .is_err());
        assert!(matches!(
            sup.stop_module("nope", Duration::from_secs(1)).await,
            Err(SupervisorError::UnknownModule(_))
        ));
    }

    #[tokio::test]
    async fn kill_interrupts_looping_module_and_allows_respawn() {
        let sup = supervisor();
        sup.spawn_module(ModuleSpec::from_bytes("hang", hang_wat()))
            .await
            .unwrap();
        sup.send_to_module("hang", Envelope::new(HOST_ID, "hang", "work", vec![]))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        let started = Instant::now();
        sup.kill_module("hang").await.unwrap();
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(state_of(&sup, "hang"), ModuleState::Killed);
        assert_eq!(sup.list_modules()[0].memory_bytes, 0);
        assert!(!sup.router().is_registered("hang"));

        sup.spawn_module(ModuleSpec::from_bytes("hang", echo_wat()))
            .await
            .unwrap();
        sup.send_to_module("hang", Envelope::new(HOST_ID, "hang", "k", b"z".to_vec()))
            .await
            .unwrap();
        assert!(sup.recv_host(Duration::from_secs(2)).await.is_some());
    }

    #[tokio::test]
    async fn compiled_module_can_be_reused_across_guest_restarts() {
        let sup = supervisor();
        let wat = echo_wat();
        let module = sup.sandbox.compile(wat.as_bytes()).unwrap();
        let wasm_bytes = wat.len() as u64;

        for generation in 0..3 {
            sup.spawn_module(ModuleSpec::from_compiled(
                "echo",
                module.clone(),
                wasm_bytes,
            ))
            .await
            .unwrap();
            assert_eq!(sup.list_modules()[0].wasm_bytes, wasm_bytes);

            sup.send_to_module(
                "echo",
                Envelope::new(HOST_ID, "echo", "echo", b"reused".to_vec()),
            )
            .await
            .unwrap();
            assert_eq!(
                sup.recv_host(Duration::from_secs(2)).await.unwrap().payload,
                b"reused"
            );

            if generation < 2 {
                sup.kill_module("echo").await.unwrap();
                assert_eq!(sup.list_modules()[0].memory_bytes, 0);
            }
        }
        sup.shutdown().await;
    }

    #[tokio::test]
    async fn shutdown_cancels_running_guests_and_releases_memory() {
        let sup = supervisor();
        sup.spawn_module(ModuleSpec::from_bytes("hang", hang_wat()))
            .await
            .unwrap();
        sup.send_to_module("hang", Envelope::new(HOST_ID, "hang", "work", vec![]))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(sup.list_modules()[0].memory_bytes > 0);

        sup.shutdown().await;

        let status = sup.list_modules().into_iter().next().unwrap();
        assert_eq!(status.state, ModuleState::Stopped);
        assert_eq!(status.memory_bytes, 0);
        assert!(!sup.router().is_registered("hang"));
    }

    #[tokio::test]
    async fn trapping_module_is_faulted_and_peers_survive() {
        let sandbox = Sandbox::new(SandboxConfig {
            call_timeout: Duration::from_millis(100),
            ..SandboxConfig::default()
        })
        .unwrap();
        let sup = Supervisor::new(sandbox);
        sup.spawn_module(ModuleSpec::from_bytes("hang", hang_wat()))
            .await
            .unwrap();
        sup.spawn_module(ModuleSpec::from_bytes("echo", echo_wat()))
            .await
            .unwrap();
        sup.send_to_module("hang", Envelope::new(HOST_ID, "hang", "work", vec![]))
            .await
            .unwrap();

        tokio::time::timeout(Duration::from_secs(5), async {
            while state_of(&sup, "hang") != ModuleState::Faulted {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("hang should fault on epoch deadline");

        sup.send_to_module("echo", Envelope::new(HOST_ID, "echo", "k", b"ok".to_vec()))
            .await
            .unwrap();
        assert_eq!(
            sup.recv_host(Duration::from_secs(2)).await.unwrap().payload,
            b"ok"
        );
    }
}
