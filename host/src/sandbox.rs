//! Wasmtime engine configuration, epoch preemption and resource limits.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use wasmtime::error::Context;
use wasmtime::{
    bail, format_err, Caller, Config, Engine, Extern, Instance, Linker, Module, ResourceLimiter,
    Result, Store, UpdateDeadline, WasmParams, WasmResults,
};

use crate::router::{Envelope, Router, RouterError};

/// Import module name under which host functions are exposed to guests.
pub const HOST_MODULE: &str = "host";
/// Host import: `send_message(to_ptr, to_len, kind_ptr, kind_len, payload_ptr, payload_len) -> i32`.
pub const SEND_MESSAGE: &str = "send_message";

pub const SEND_OK: i32 = 0;
pub const SEND_ERR_UNKNOWN_RECIPIENT: i32 = -1;
pub const SEND_ERR_FULL: i32 = -2;
pub const SEND_ERR_CLOSED: i32 = -3;
pub const SEND_ERR_BAD_ARGS: i32 = -4;

const MAX_PAYLOAD_BYTES: usize = 1 << 20;
const WASM_PAGE: usize = 65536;

#[derive(Debug, Clone)]
pub struct SandboxConfig {
    pub max_memory_bytes: usize,
    pub max_table_elements: usize,
    pub max_tables: usize,
    pub max_instances: usize,
    /// How often the engine epoch is incremented.
    pub epoch_interval: Duration,
    /// Maximum wall-clock time a single guest call may run before trapping.
    pub call_timeout: Duration,
}

impl Default for SandboxConfig {
    fn default() -> Self {
        Self {
            max_memory_bytes: 64 * WASM_PAGE * 16, // 64 MiB
            max_table_elements: 10_000,
            max_tables: 4,
            max_instances: 1,
            epoch_interval: Duration::from_millis(10),
            call_timeout: Duration::from_secs(5),
        }
    }
}

impl SandboxConfig {
    fn call_budget_ticks(&self) -> u64 {
        let interval = self.epoch_interval.as_nanos().max(1);
        let ticks = self.call_timeout.as_nanos().div_ceil(interval);
        u64::try_from(ticks).unwrap_or(u64::MAX).max(1)
    }
}

/// Cross-task control surface shared between a running guest and its owner.
#[derive(Default)]
pub struct ModuleControl {
    pub kill: AtomicBool,
    pub sent: AtomicU64,
    /// Wall-clock nanoseconds spent inside guest calls (updated live, every epoch tick).
    pub busy_nanos: AtomicU64,
    /// Current / peak linear memory in bytes, as granted by the limiter.
    pub memory_bytes: AtomicU64,
    pub peak_memory_bytes: AtomicU64,
}

/// Per-`Store` resource limiter.
pub struct ModuleLimiter {
    control: Arc<ModuleControl>,
    max_memory_bytes: usize,
    max_table_elements: usize,
    max_tables: usize,
    max_instances: usize,
}

impl ResourceLimiter for ModuleLimiter {
    fn memory_growing(
        &mut self,
        _current: usize,
        desired: usize,
        _maximum: Option<usize>,
    ) -> Result<bool> {
        // `Ok(false)` makes `memory.grow` return -1 (or fails instantiation).
        if desired > self.max_memory_bytes {
            return Ok(false);
        }
        let bytes = desired as u64;
        self.control.memory_bytes.store(bytes, Ordering::Relaxed);
        self.control
            .peak_memory_bytes
            .fetch_max(bytes, Ordering::Relaxed);
        Ok(true)
    }

    fn table_growing(
        &mut self,
        _current: usize,
        desired: usize,
        _maximum: Option<usize>,
    ) -> Result<bool> {
        Ok(desired <= self.max_table_elements)
    }

    fn instances(&self) -> usize {
        self.max_instances
    }

    fn tables(&self) -> usize {
        self.max_tables
    }

    fn memories(&self) -> usize {
        1
    }
}

/// State stored inside each guest `Store`.
pub struct HostState {
    id: String,
    router: Router,
    control: Arc<ModuleControl>,
    limiter: ModuleLimiter,
    ticks: u64,
    budget: u64,
    last_accounted: Instant,
}

impl HostState {
    /// Adds the time since the last accounting point to the module's busy counter.
    fn account_busy(&mut self) {
        let now = Instant::now();
        let nanos = now.duration_since(self.last_accounted).as_nanos();
        self.last_accounted = now;
        self.control
            .busy_nanos
            .fetch_add(u64::try_from(nanos).unwrap_or(u64::MAX), Ordering::Relaxed);
    }
}

/// Owns the engine and the background epoch ticker.
pub struct Sandbox {
    engine: Engine,
    config: SandboxConfig,
    stop_ticker: Arc<AtomicBool>,
}

impl Sandbox {
    pub fn new(config: SandboxConfig) -> Result<Arc<Self>> {
        let mut wasm_config = Config::new();
        wasm_config.epoch_interruption(true);
        let engine = Engine::new(&wasm_config)?;

        let stop_ticker = Arc::new(AtomicBool::new(false));
        let ticker_engine = engine.clone();
        let ticker_stop = stop_ticker.clone();
        let interval = config.epoch_interval;
        std::thread::Builder::new()
            .name("epoch-ticker".into())
            .spawn(move || {
                while !ticker_stop.load(Ordering::Relaxed) {
                    std::thread::sleep(interval);
                    ticker_engine.increment_epoch();
                }
            })
            .context("failed to start epoch ticker")?;

        log!(
            "[SANDBOX] engine ready: epoch={:?} call_timeout={:?} max_memory={}B",
            config.epoch_interval,
            config.call_timeout,
            config.max_memory_bytes
        );
        Ok(Arc::new(Self {
            engine,
            config,
            stop_ticker,
        }))
    }

    pub fn config(&self) -> &SandboxConfig {
        &self.config
    }

    /// Compiles Wasm binary (or WAT text) into a module.
    pub fn compile(&self, bytes: &[u8]) -> Result<Module> {
        Module::new(&self.engine, bytes)
    }

    /// Creates an isolated store + linker + instance for `module`.
    pub async fn instantiate(
        &self,
        id: &str,
        module: &Module,
        router: Router,
        control: Arc<ModuleControl>,
    ) -> Result<GuestInstance> {
        let mut linker = Linker::new(&self.engine);
        linker.func_wrap(HOST_MODULE, SEND_MESSAGE, send_message)?;

        let state = HostState {
            id: id.to_string(),
            router,
            control: control.clone(),
            limiter: ModuleLimiter {
                control,
                max_memory_bytes: self.config.max_memory_bytes,
                max_table_elements: self.config.max_table_elements,
                max_tables: self.config.max_tables,
                max_instances: self.config.max_instances,
            },
            ticks: 0,
            budget: self.config.call_budget_ticks(),
            last_accounted: Instant::now(),
        };
        let mut store = Store::new(&self.engine, state);
        store.limiter(|s| &mut s.limiter);
        // Yield to the async executor on every epoch so the task stays
        // cancellable, and trap once the call budget or kill flag trips.
        store.epoch_deadline_callback(|mut ctx| {
            let state = ctx.data_mut();
            state.account_busy();
            if state.control.kill.load(Ordering::Relaxed) {
                bail!("module `{}` killed", state.id);
            }
            state.ticks += 1;
            if state.ticks > state.budget {
                bail!("epoch deadline exceeded in module `{}`", state.id);
            }
            Ok(UpdateDeadline::Yield(1))
        });
        store.set_epoch_deadline(1);

        let instance = linker
            .instantiate_async(&mut store, module)
            .await
            .with_context(|| format!("failed to instantiate module `{id}`"))?;
        Ok(GuestInstance { store, instance })
    }
}

impl Drop for Sandbox {
    fn drop(&mut self) {
        self.stop_ticker.store(true, Ordering::Relaxed);
    }
}

fn send_message(
    mut caller: Caller<'_, HostState>,
    to_ptr: i32,
    to_len: i32,
    kind_ptr: i32,
    kind_len: i32,
    payload_ptr: i32,
    payload_len: i32,
) -> i32 {
    let Some(Extern::Memory(memory)) = caller.get_export("memory") else {
        return SEND_ERR_BAD_ARGS;
    };
    let data = memory.data(&caller);
    let read = |ptr: i32, len: i32| -> Option<Vec<u8>> {
        let (start, len) = (ptr as u32 as usize, len as u32 as usize);
        if len > MAX_PAYLOAD_BYTES {
            return None;
        }
        data.get(start..start.checked_add(len)?).map(<[u8]>::to_vec)
    };
    let (Some(to), Some(kind), Some(payload)) = (
        read(to_ptr, to_len),
        read(kind_ptr, kind_len),
        read(payload_ptr, payload_len),
    ) else {
        return SEND_ERR_BAD_ARGS;
    };
    let (Ok(to), Ok(kind)) = (String::from_utf8(to), String::from_utf8(kind)) else {
        return SEND_ERR_BAD_ARGS;
    };

    let state = caller.data();
    let envelope = Envelope::new(state.id.clone(), to, kind, payload);
    match state.router.route_guest(envelope) {
        Ok(()) => {
            state.control.sent.fetch_add(1, Ordering::Relaxed);
            SEND_OK
        }
        Err(RouterError::UnknownRecipient(_)) => SEND_ERR_UNKNOWN_RECIPIENT,
        Err(RouterError::ChannelFull(_)) => SEND_ERR_FULL,
        Err(RouterError::ChannelClosed(_)) => SEND_ERR_CLOSED,
        Err(RouterError::DuplicateEndpoint(_)) => SEND_ERR_BAD_ARGS,
    }
}

/// A live guest instance with its own store, memory and limits.
pub struct GuestInstance {
    store: Store<HostState>,
    instance: Instance,
}

impl GuestInstance {
    fn reset_deadline(&mut self) {
        self.store.data_mut().ticks = 0;
        self.store.set_epoch_deadline(1);
    }

    /// Calls an exported function under the epoch deadline.
    pub async fn call<P, R>(&mut self, name: &str, params: P) -> Result<R>
    where
        P: WasmParams + Send + Sync,
        R: WasmResults + Send + Sync,
    {
        let func = self
            .instance
            .get_typed_func::<P, R>(&mut self.store, name)
            .with_context(|| format!("missing or mistyped export `{name}`"))?;
        self.reset_deadline();
        self.store.data_mut().last_accounted = Instant::now();
        let result = func.call_async(&mut self.store, params).await;
        self.store.data_mut().account_busy();
        result
    }

    /// Current size of the guest's exported `memory`, in bytes.
    pub fn memory_size(&mut self) -> Result<usize> {
        let memory = self
            .instance
            .get_memory(&mut self.store, "memory")
            .ok_or_else(|| format_err!("guest exports no `memory`"))?;
        Ok(memory.data_size(&self.store))
    }

    /// Delivers an envelope through the guest ABI:
    /// `alloc(len) -> ptr` then `handle_message(ptr, from_len, kind_len, payload_len) -> i32`,
    /// where the buffer at `ptr` holds `from ++ kind ++ payload`.
    pub async fn deliver(&mut self, envelope: &Envelope) -> Result<i32> {
        let mut buffer =
            Vec::with_capacity(envelope.from.len() + envelope.kind.len() + envelope.payload.len());
        buffer.extend_from_slice(envelope.from.as_bytes());
        buffer.extend_from_slice(envelope.kind.as_bytes());
        buffer.extend_from_slice(&envelope.payload);
        let len = i32::try_from(buffer.len()).context("envelope too large")?;

        let ptr: i32 = self.call("alloc", len).await?;
        let memory = self
            .instance
            .get_memory(&mut self.store, "memory")
            .ok_or_else(|| format_err!("guest exports no `memory`"))?;
        memory
            .write(&mut self.store, ptr as u32 as usize, &buffer)
            .context("guest alloc returned an out-of-bounds pointer")?;

        self.call(
            "handle_message",
            (
                ptr,
                envelope.from.len() as i32,
                envelope.kind.len() as i32,
                envelope.payload.len() as i32,
            ),
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::COUNTER_WAT;

    fn test_config() -> SandboxConfig {
        SandboxConfig {
            max_memory_bytes: 4 * WASM_PAGE,
            call_timeout: Duration::from_millis(100),
            ..SandboxConfig::default()
        }
    }

    async fn instance(sandbox: &Sandbox, wat: &str) -> Result<GuestInstance> {
        let module = sandbox.compile(wat.as_bytes())?;
        sandbox
            .instantiate("t", &module, Router::new(), Arc::default())
            .await
    }

    #[tokio::test]
    async fn memory_growth_beyond_cap_fails_cleanly() {
        let sandbox = Sandbox::new(test_config()).unwrap();
        let mut guest = instance(&sandbox, COUNTER_WAT).await.unwrap();

        let old: i32 = guest.call("grow", 2).await.unwrap();
        assert_eq!(old, 1);
        assert_eq!(guest.memory_size().unwrap(), 3 * WASM_PAGE);
        let denied: i32 = guest.call("grow", 10).await.unwrap();
        assert_eq!(denied, -1);
        assert_eq!(guest.memory_size().unwrap(), 3 * WASM_PAGE);
    }

    #[tokio::test]
    async fn oversized_initial_memory_is_rejected() {
        let sandbox = Sandbox::new(test_config()).unwrap();
        let wat = r#"(module (memory (export "memory") 100))"#;
        assert!(instance(&sandbox, wat).await.is_err());
    }

    #[tokio::test]
    async fn infinite_loop_is_interrupted_by_epoch() {
        let sandbox = Sandbox::new(test_config()).unwrap();
        let wat = r#"(module (func (export "spin") (loop br 0)))"#;
        let mut guest = instance(&sandbox, wat).await.unwrap();

        let result = tokio::time::timeout(Duration::from_secs(5), guest.call::<(), ()>("spin", ()))
            .await
            .expect("spin must not hang the host");
        let err = format!("{:#}", result.unwrap_err());
        assert!(err.contains("epoch deadline exceeded"), "{err}");
    }

    #[tokio::test]
    async fn kill_flag_traps_running_guest() {
        let sandbox = Sandbox::new(SandboxConfig {
            call_timeout: Duration::from_secs(30),
            ..test_config()
        })
        .unwrap();
        let control = Arc::new(ModuleControl::default());
        let wat = r#"(module (func (export "spin") (loop br 0)))"#;
        let module = sandbox.compile(wat.as_bytes()).unwrap();
        let mut guest = sandbox
            .instantiate("t", &module, Router::new(), control.clone())
            .await
            .unwrap();

        control.kill.store(true, Ordering::Relaxed);
        let result = tokio::time::timeout(Duration::from_secs(5), guest.call::<(), ()>("spin", ()))
            .await
            .expect("kill must interrupt the guest");
        assert!(format!("{:#}", result.unwrap_err()).contains("killed"));
    }

    #[tokio::test]
    async fn instances_do_not_share_state_or_memory() {
        let sandbox = Sandbox::new(test_config()).unwrap();
        let mut a = instance(&sandbox, COUNTER_WAT).await.unwrap();
        let mut b = instance(&sandbox, COUNTER_WAT).await.unwrap();

        assert_eq!(a.call::<(), i32>("inc", ()).await.unwrap(), 1);
        assert_eq!(a.call::<(), i32>("inc", ()).await.unwrap(), 2);
        assert_eq!(b.call::<(), i32>("inc", ()).await.unwrap(), 1);

        a.call::<(i32, i32), ()>("poke", (0, 42)).await.unwrap();
        assert_eq!(a.call::<i32, i32>("peek", 0).await.unwrap(), 42);
        assert_eq!(b.call::<i32, i32>("peek", 0).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn unknown_imports_are_not_linked() {
        let sandbox = Sandbox::new(test_config()).unwrap();
        let wat = r#"(module (import "wasi_snapshot_preview1" "fd_write"
            (func (param i32 i32 i32 i32) (result i32))))"#;
        assert!(instance(&sandbox, wat).await.is_err());
    }
}
