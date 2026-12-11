//! End-to-end tests driving real `.wasm` guest artifacts.

use std::path::PathBuf;
use std::process::Command;
use std::sync::Once;
use std::time::{Duration, Instant};

use host::router::{Envelope, HOST_ID};
use host::sandbox::{Sandbox, SandboxConfig};
use host::signal;
use host::supervisor::{ModuleSpec, ModuleState, Supervisor};
use serde::{Deserialize, Serialize};

const WAIT: Duration = Duration::from_secs(5);
const GUESTS: [&str; 4] = ["guest_ping", "guest_pong", "guest_hang", "guest_signal"];

#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct JsonPayload {
    data: String,
}

fn target_dir() -> PathBuf {
    std::env::var_os("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/../target")))
}

fn find_wasm(name: &str) -> Option<PathBuf> {
    let base = target_dir().join("wasm32-unknown-unknown");
    ["release", "debug"]
        .iter()
        .map(|profile| base.join(profile).join(format!("{name}.wasm")))
        .find(|path| path.metadata().is_ok_and(|m| m.len() > 0))
}

/// Builds the guests on first use if the artifacts are not there yet.
fn wasm(name: &str) -> PathBuf {
    static BUILD: Once = Once::new();
    BUILD.call_once(|| {
        if GUESTS.iter().all(|g| find_wasm(g).is_some()) {
            return;
        }
        let status = Command::new(env!("CARGO"))
            .args(["build", "--release", "--target", "wasm32-unknown-unknown"])
            .args([
                "-p",
                "guest_ping",
                "-p",
                "guest_pong",
                "-p",
                "guest_hang",
                "-p",
                "guest_signal",
            ])
            .status()
            .expect("failed to run cargo");
        assert!(status.success(), "building wasm guests failed");
    });
    find_wasm(name).unwrap_or_else(|| panic!("{name}.wasm not found; run scripts/build-wasm.sh"))
}

fn supervisor() -> Supervisor {
    let supervisor = Supervisor::new(Sandbox::new(SandboxConfig::default()).unwrap());
    supervisor.set_trace_enabled(true);
    supervisor
}

async fn spawn(sup: &Supervisor, id: &str, guest: &str) {
    sup.spawn_module(ModuleSpec::from_path(id, wasm(guest)))
        .await
        .unwrap();
}

async fn run_exchange(sup: &Supervisor, text: &str) -> Envelope {
    sup.send_to_module(
        "ping",
        Envelope::new(HOST_ID, "ping", "start", text.as_bytes()),
    )
    .await
    .unwrap();
    sup.recv_host(WAIT).await.expect("ping never reported done")
}

#[tokio::test]
async fn ping_pong_payload_routing() {
    let sup = supervisor();
    spawn(&sup, "ping", "guest_ping").await;
    spawn(&sup, "pong", "guest_pong").await;

    let done = run_exchange(&sup, "hello").await;
    assert_eq!((done.from.as_str(), done.kind.as_str()), ("ping", "done"));
    assert_eq!(done.payload, b"count=3;HELLO!!!");

    let trace: Vec<_> = sup
        .router()
        .trace()
        .into_iter()
        .map(|e| (e.from, e.to, e.kind, String::from_utf8(e.payload).unwrap()))
        .collect();
    let step = |from: &str, to: &str, kind: &str, payload: &str| {
        (
            from.to_string(),
            to.to_string(),
            kind.to_string(),
            payload.to_string(),
        )
    };
    assert_eq!(
        trace,
        vec![
            step("host", "ping", "start", "hello"),
            step("ping", "pong", "ping", "hello"),
            step("pong", "ping", "pong", "HELLO!"),
            step("ping", "pong", "ping", "HELLO!"),
            step("pong", "ping", "pong", "HELLO!!"),
            step("ping", "pong", "ping", "HELLO!!"),
            step("pong", "ping", "pong", "HELLO!!!"),
            step("ping", "host", "done", "count=3;HELLO!!!"),
        ]
    );

    let status = sup.list_modules();
    let ping = status.iter().find(|m| m.id == "ping").unwrap();
    let pong = status.iter().find(|m| m.id == "pong").unwrap();
    assert_eq!((ping.messages_received, ping.messages_sent), (4, 4));
    assert_eq!((pong.messages_received, pong.messages_sent), (3, 3));
}

#[tokio::test]
async fn json_ping_pong_parses_and_reserializes_each_message() {
    let sup = supervisor();
    spawn(&sup, "ping", "guest_ping").await;
    spawn(&sup, "pong", "guest_pong").await;
    let object = JsonPayload {
        data: "R4nd0mD4t4NotRepetitive".into(),
    };
    let payload = serde_json::to_vec(&object).unwrap();

    sup.send_to_module(
        "ping",
        Envelope::new(HOST_ID, "ping", "json_start", payload.clone()),
    )
    .await
    .unwrap();
    let done = sup
        .recv_host(WAIT)
        .await
        .expect("JSON exchange did not finish");
    assert_eq!(
        (done.from.as_str(), done.kind.as_str()),
        ("ping", "json_done")
    );
    assert_eq!(
        serde_json::from_slice::<JsonPayload>(&done.payload).unwrap(),
        object
    );

    let trace = sup.router().trace();
    assert_eq!(trace.len(), 8);
    let path: Vec<_> = trace
        .iter()
        .map(|envelope| {
            (
                envelope.from.as_str(),
                envelope.to.as_str(),
                envelope.kind.as_str(),
            )
        })
        .collect();
    assert_eq!(
        path,
        [
            ("host", "ping", "json_start"),
            ("ping", "pong", "json_ping"),
            ("pong", "ping", "json_pong"),
            ("ping", "pong", "json_ping"),
            ("pong", "ping", "json_pong"),
            ("ping", "pong", "json_ping"),
            ("pong", "ping", "json_pong"),
            ("ping", "host", "json_done"),
        ]
    );
    for envelope in trace {
        assert_eq!(envelope.payload, payload);
        assert_eq!(
            serde_json::from_slice::<JsonPayload>(&envelope.payload).unwrap(),
            object
        );
    }
    let status = sup.list_modules();
    let ping = status.iter().find(|module| module.id == "ping").unwrap();
    let pong = status.iter().find(|module| module.id == "pong").unwrap();
    assert_eq!((ping.messages_received, ping.messages_sent), (4, 4));
    assert_eq!((pong.messages_received, pong.messages_sent), (3, 3));
}

#[tokio::test]
async fn kill_runaway_module_and_host_survives() {
    let sup = supervisor();
    spawn(&sup, "ping", "guest_ping").await;
    spawn(&sup, "pong", "guest_pong").await;
    spawn(&sup, "hang", "guest_hang").await;

    sup.send_to_module("hang", Envelope::new(HOST_ID, "hang", "work", vec![]))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let started = Instant::now();
    sup.kill_module("hang").await.unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(sup
        .send_to_module("hang", Envelope::new(HOST_ID, "hang", "work", vec![]))
        .await
        .is_err());

    let done = run_exchange(&sup, "alive").await;
    assert_eq!(done.payload, b"count=3;ALIVE!!!");
    let hang = sup
        .list_modules()
        .into_iter()
        .find(|m| m.id == "hang")
        .unwrap();
    assert_eq!(hang.state, ModuleState::Killed);
}

#[tokio::test]
async fn graceful_stop_and_restart() {
    let sup = supervisor();
    spawn(&sup, "ping", "guest_ping").await;
    spawn(&sup, "pong", "guest_pong").await;
    assert_eq!(run_exchange(&sup, "one").await.payload, b"count=3;ONE!!!");

    sup.stop_module("ping", Duration::from_secs(2))
        .await
        .unwrap();
    assert!(sup
        .send_to_module(
            "ping",
            Envelope::new(HOST_ID, "ping", "start", b"x".to_vec())
        )
        .await
        .is_err());

    spawn(&sup, "ping", "guest_ping").await;
    assert_eq!(run_exchange(&sup, "two").await.payload, b"count=3;TWO!!!");
}

#[tokio::test]
async fn signal_ring_completes_each_origin_trip() {
    let sup = supervisor();
    let ids = signal::module_ids(4).unwrap();
    for id in &ids {
        spawn(&sup, id, "guest_signal").await;
    }
    signal::configure_ring(&sup, &ids, WAIT).await.unwrap();
    let before = sup
        .list_modules()
        .into_iter()
        .map(|module| (module.id, (module.messages_received, module.messages_sent)))
        .collect::<std::collections::HashMap<_, _>>();

    signal::exchange(&sup, &ids, 2, b"trip-payload", WAIT)
        .await
        .unwrap();

    for module in sup.list_modules() {
        let (received, sent) = before.get(&module.id).copied().unwrap();
        assert_eq!(module.messages_received - received, 5 * 2);
        assert_eq!(module.messages_sent - sent, 5 * 2);
    }
}

#[test]
fn binary_prints_required_markers() {
    for g in GUESTS {
        wasm(g);
    }
    let wasm_dir = wasm("guest_ping").parent().unwrap().to_path_buf();
    let output = Command::new(env!("CARGO_BIN_EXE_host"))
        .arg("--wasm-dir")
        .arg(wasm_dir)
        .output()
        .expect("failed to run host binary");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        output.status.success(),
        "host exited with {:?}\n{text}",
        output.status
    );
    for marker in [
        "[RESULT] ping-pong completed",
        "[RESULT] killed runaway module hang",
        "[RESULT] host healthy",
    ] {
        assert!(text.contains(marker), "missing `{marker}` in:\n{text}");
    }
}
