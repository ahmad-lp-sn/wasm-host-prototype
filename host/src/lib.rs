//! Async Wasm micro-service host: sandboxed modules, message router and supervisor.

use std::sync::atomic::{AtomicBool, Ordering};

static QUIET: AtomicBool = AtomicBool::new(false);

/// Silences the `[ROUTER]`/`[SANDBOX]`/`[SUPERVISOR]` log lines (used by benchmarks).
pub fn set_quiet(quiet: bool) {
    QUIET.store(quiet, Ordering::Relaxed);
}

pub fn is_quiet() -> bool {
    QUIET.load(Ordering::Relaxed)
}

macro_rules! log {
    ($($arg:tt)*) => {
        if !$crate::is_quiet() {
            println!($($arg)*);
        }
    };
}

pub mod router;
pub mod sandbox;
pub mod signal;
pub mod supervisor;

use std::path::PathBuf;

/// Directory holding the compiled guest artifacts. Override with `WASM_DIR`.
pub fn default_wasm_dir() -> PathBuf {
    if let Some(dir) = std::env::var_os("WASM_DIR") {
        return PathBuf::from(dir);
    }
    let target = std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/../target")));
    target.join("wasm32-unknown-unknown/release")
}

#[cfg(test)]
pub(crate) mod test_support {
    pub const COUNTER_WAT: &str = r#"(module
      (memory (export "memory") 1)
      (global $n (mut i32) (i32.const 0))
      (func (export "grow") (param i32) (result i32) (memory.grow (local.get 0)))
      (func (export "inc") (result i32)
        (global.set $n (i32.add (global.get $n) (i32.const 1)))
        (global.get $n))
      (func (export "poke") (param i32 i32) (i32.store (local.get 0) (local.get 1)))
      (func (export "peek") (param i32) (result i32) (i32.load (local.get 0))))"#;

    const PRELUDE: &str = r#"
      (import "host" "send_message" (func $send (param i32 i32 i32 i32 i32 i32) (result i32)))
      (memory (export "memory") 1)
      (data (i32.const 0) "hostecho")
      (global $bump (mut i32) (i32.const 1024))
      (func (export "alloc") (param $len i32) (result i32)
        (local $p i32)
        (local.set $p (global.get $bump))
        (global.set $bump (i32.add (local.get $p) (local.get $len)))
        (local.get $p))"#;

    /// Replies to "host" with kind "echo" and the received payload.
    pub fn echo_wat() -> String {
        format!(
            r#"(module {PRELUDE}
      (func (export "handle_message") (param $ptr i32) (param $fl i32) (param $kl i32) (param $pl i32) (result i32)
        (drop (call $send (i32.const 0) (i32.const 4) (i32.const 4) (i32.const 4)
          (i32.add (local.get $ptr) (i32.add (local.get $fl) (local.get $kl)))
          (local.get $pl)))
        (global.set $bump (i32.const 1024))
        (i32.const 0)))"#
        )
    }

    /// Spins forever on every message.
    pub fn hang_wat() -> String {
        format!(
            r#"(module {PRELUDE}
      (func (export "handle_message") (param i32 i32 i32 i32) (result i32)
        (loop $l (br $l))
        (i32.const 0)))"#
        )
    }
}
