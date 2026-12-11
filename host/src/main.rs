//! Demo service: ping/pong exchange, runaway-module kill, graceful shutdown.

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{ensure, Context, Result};
use host::router::{Envelope, HOST_ID};
use host::sandbox::{Sandbox, SandboxConfig};
use host::supervisor::{ModuleSpec, Supervisor};

const WAIT: Duration = Duration::from_secs(5);

async fn ping_pong(sup: &Supervisor, text: &str) -> Result<()> {
    sup.send_to_module(
        "ping",
        Envelope::new(HOST_ID, "ping", "start", text.as_bytes()),
    )
    .await?;
    let done = sup
        .recv_host(WAIT)
        .await
        .context("timed out waiting for ping to finish")?;
    let expected = format!("count=3;{}!!!", text.to_ascii_uppercase());
    ensure!(
        done.from == "ping" && done.kind == "done" && done.payload == expected.as_bytes(),
        "unexpected result: {} {} {:?}",
        done.from,
        done.kind,
        String::from_utf8_lossy(&done.payload)
    );
    Ok(())
}

async fn run(wasm_dir: &Path) -> Result<()> {
    let sandbox = Sandbox::new(SandboxConfig::default())?;
    let sup = Supervisor::new(sandbox);
    let wasm = |name: &str| wasm_dir.join(format!("guest_{name}.wasm"));

    for name in ["ping", "pong"] {
        sup.spawn_module(ModuleSpec::from_path(name, wasm(name)))
            .await?;
    }

    ping_pong(&sup, "hello").await?;
    println!("[RESULT] ping-pong completed");

    sup.spawn_module(ModuleSpec::from_path("hang", wasm("hang")))
        .await?;
    sup.send_to_module("hang", Envelope::new(HOST_ID, "hang", "work", Vec::new()))
        .await?;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let started = Instant::now();
    sup.kill_module("hang").await?;
    let elapsed = started.elapsed();
    ensure!(elapsed < Duration::from_secs(2), "kill took {elapsed:?}");
    println!("[RESULT] killed runaway module hang in {elapsed:?}");

    ping_pong(&sup, "still alive").await?;
    println!("[RESULT] host healthy");

    for name in ["ping", "pong"] {
        sup.stop_module(name, Duration::from_secs(2)).await?;
    }
    for status in sup.list_modules() {
        println!(
            "[SUPERVISOR] {} state={:?} received={} sent={}",
            status.id, status.state, status.messages_received, status.messages_sent
        );
    }
    println!("[RESULT] clean shutdown");
    Ok(())
}

#[tokio::main]
async fn main() {
    let mut args = std::env::args().skip(1);
    let mut dir: PathBuf = host::default_wasm_dir();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--wasm-dir" => match args.next() {
                Some(value) => dir = PathBuf::from(value),
                None => {
                    eprintln!("--wasm-dir requires a value");
                    std::process::exit(2);
                }
            },
            other => {
                eprintln!("unknown argument `{other}`\nusage: host [--wasm-dir <dir>]");
                std::process::exit(2);
            }
        }
    }

    if let Err(err) = run(&dir).await {
        eprintln!("[RESULT] failure: {err:#}");
        std::process::exit(1);
    }
}
