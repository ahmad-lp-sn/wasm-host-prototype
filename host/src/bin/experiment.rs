//! Runs latency / responsiveness / throughput experiments against the real guest
//! artifacts and writes a single interactive HTML report.
//!
//! usage: experiment [--out report/report.html] [--wasm-dir <dir>]

use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{ensure, Context, Result};
use host::router::{Envelope, HOST_ID};
use host::sandbox::{Sandbox, SandboxConfig};
use host::supervisor::{ModuleSpec, Supervisor};

const TEMPLATE: &str = include_str!("../../../report/template.html");
const WAIT: Duration = Duration::from_secs(10);

struct Series {
    id: &'static str,
    group: &'static str,
    title: &'static str,
    description: &'static str,
    samples_us: Vec<u128>,
}

struct Sample {
    t_ms: u128,
    rss_kb: u64,
    cpu_ms: u64,
    threads: u64,
    /// (module id, busy microseconds, memory bytes, state)
    modules: Vec<(String, u64, u64, String)>,
}

/// (resident KiB, peak resident KiB, CPU ms, threads) of this process; zeros off Linux.
fn proc_stats() -> (u64, u64, u64, u64) {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let field = |name: &str| {
        status
            .lines()
            .find_map(|l| l.strip_prefix(name))
            .and_then(|v| v.split_whitespace().next())
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    };
    let stat = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let ticks: u64 = stat
        .rsplit_once(')')
        .map(|(_, rest)| {
            let f: Vec<&str> = rest.split_whitespace().collect();
            let get = |i: usize| f.get(i).and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
            get(11) + get(12)
        })
        .unwrap_or(0);
    (
        field("VmRSS:"),
        field("VmHWM:"),
        ticks * 10,
        field("Threads:"),
    )
}

async fn exchange(sup: &Supervisor, text: &str) -> Result<Duration> {
    let started = Instant::now();
    sup.send_to_module(
        "ping",
        Envelope::new(HOST_ID, "ping", "start", text.as_bytes()),
    )
    .await?;
    let done = sup.recv_host(WAIT).await.context("ping never finished")?;
    let elapsed = started.elapsed();
    ensure!(done.kind == "done", "unexpected reply {}", done.kind);
    Ok(elapsed)
}

async fn exchanges(sup: &Supervisor, n: usize) -> Result<Vec<u128>> {
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(exchange(sup, "hello").await?.as_micros());
    }
    Ok(out)
}

fn json_array(values: &[u128]) -> String {
    let items: Vec<String> = values.iter().map(u128::to_string).collect();
    format!("[{}]", items.join(","))
}

fn json_str(s: &str) -> String {
    format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\""))
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut out = PathBuf::from("report/report.html");
    let mut wasm_dir = host::default_wasm_dir();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--out" => out = args.next().context("--out needs a value")?.into(),
            "--wasm-dir" => wasm_dir = args.next().context("--wasm-dir needs a value")?.into(),
            other => anyhow::bail!("unknown argument `{other}`"),
        }
    }
    host::set_quiet(true);

    let config = SandboxConfig::default();
    let epoch_ms = config.epoch_interval.as_millis();
    let sup = Arc::new(Supervisor::new(Sandbox::new(config)?));
    let clock = Instant::now();
    let timeline = Arc::new(Mutex::new(Vec::<Sample>::new()));
    let phases = Arc::new(Mutex::new(Vec::<(&'static str, u128)>::new()));
    let sampler = {
        let (sup, timeline) = (sup.clone(), timeline.clone());
        tokio::spawn(async move {
            loop {
                let (rss_kb, _, cpu_ms, threads) = proc_stats();
                let modules = sup
                    .list_modules()
                    .into_iter()
                    .map(|m| {
                        (
                            m.id,
                            m.busy_micros,
                            m.memory_bytes,
                            format!("{:?}", m.state),
                        )
                    })
                    .collect();
                timeline.lock().unwrap().push(Sample {
                    t_ms: clock.elapsed().as_millis(),
                    rss_kb,
                    cpu_ms,
                    threads,
                    modules,
                });
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
    };
    let phase = |name: &'static str| {
        phases
            .lock()
            .unwrap()
            .push((name, clock.elapsed().as_millis()))
    };
    let wasm = |name: &str| wasm_dir.join(format!("guest_{name}.wasm"));
    let mut series = Vec::new();
    let mut scalars: Vec<(String, f64, &str)> = Vec::new();

    phase("spawn/stop cycles");
    eprintln!("spawn/stop latency");
    let (mut spawn, mut stop) = (Vec::new(), Vec::new());
    for _ in 0..30 {
        let t = Instant::now();
        sup.spawn_module(ModuleSpec::from_path("tmp", wasm("ping")))
            .await?;
        spawn.push(t.elapsed().as_micros());
        let t = Instant::now();
        sup.stop_module("tmp", Duration::from_secs(2)).await?;
        stop.push(t.elapsed().as_micros());
    }
    series.push(Series {
        id: "spawn",
        group: "lifecycle",
        title: "Module spawn",
        description: "spawn_module: read .wasm, compile, instantiate, register, start task.",
        samples_us: spawn,
    });
    series.push(Series {
        id: "stop",
        group: "lifecycle",
        title: "Graceful stop",
        description: "stop_module on an idle module, until its task has exited.",
        samples_us: stop,
    });

    sup.spawn_module(ModuleSpec::from_path("ping", wasm("ping")))
        .await?;
    sup.spawn_module(ModuleSpec::from_path("pong", wasm("pong")))
        .await?;
    exchanges(&sup, 20).await?; // warm-up

    phase("baseline exchanges");
    eprintln!("baseline round trip");
    let baseline = exchanges(&sup, 300).await?;
    series.push(Series {
        id: "roundtrip",
        group: "latency",
        title: "Ping-pong exchange",
        description: "host -> ping -> pong -> ping -> pong -> ping -> pong -> ping -> host (8 routed messages, 3 round trips).",
        samples_us: baseline.clone(),
    });

    phase("payload sizes");
    for (id, bytes, title) in [
        ("payload_16", 16usize, "16 B payload"),
        ("payload_1k", 1024, "1 KiB payload"),
        ("payload_16k", 16 * 1024, "16 KiB payload"),
        ("payload_256k", 256 * 1024, "256 KiB payload"),
    ] {
        let text = "a".repeat(bytes);
        let mut samples = Vec::new();
        for _ in 0..60 {
            samples.push(exchange(&sup, &text).await?.as_micros());
        }
        series.push(Series {
            id,
            group: "payload",
            title,
            description: "Full ping-pong exchange (8 hops) carrying this payload size; each hop copies it through host and guest memory.",
            samples_us: samples,
        });
    }

    phase("kill loop");
    eprintln!("kill latency + responsiveness");
    let mut kill = Vec::new();
    for _ in 0..20 {
        sup.spawn_module(ModuleSpec::from_path("hang", wasm("hang")))
            .await?;
        sup.send_to_module("hang", Envelope::new(HOST_ID, "hang", "work", Vec::new()))
            .await?;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let t = Instant::now();
        sup.kill_module("hang").await?;
        kill.push(t.elapsed().as_micros());
    }
    series.push(Series {
        id: "kill",
        group: "lifecycle",
        title: "Preemptive kill",
        description: "kill_module on a module spinning in an infinite loop (50 ms into its call).",
        samples_us: kill,
    });

    phase("peers while hang spins");
    sup.spawn_module(ModuleSpec::from_path("hang", wasm("hang")))
        .await?;
    sup.send_to_module("hang", Envelope::new(HOST_ID, "hang", "work", Vec::new()))
        .await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let during = exchanges(&sup, 300).await?;
    sup.kill_module("hang").await?;
    phase("peers after kill");
    let after = exchanges(&sup, 300).await?;
    for (id, title, description, samples) in [
        (
            "resp_before",
            "Before hang",
            "Peer exchange latency with no runaway module.",
            baseline,
        ),
        (
            "resp_during",
            "During hang",
            "Peer exchange latency while `hang` spins in an infinite loop.",
            during,
        ),
        (
            "resp_after",
            "After kill",
            "Peer exchange latency after `hang` was killed.",
            after,
        ),
    ] {
        series.push(Series {
            id,
            group: "responsiveness",
            title,
            description,
            samples_us: samples,
        });
    }

    phase("throughput burst");
    eprintln!("throughput");
    let before: u64 = sup.list_modules().iter().map(|m| m.messages_received).sum();
    let total = 1000usize;
    let window = 16usize;
    let started = Instant::now();
    let (mut sent, mut done) = (0, 0);
    while done < total {
        while sent < total && sent - done < window {
            sup.send_to_module(
                "ping",
                Envelope::new(HOST_ID, "ping", "start", b"load".to_vec()),
            )
            .await?;
            sent += 1;
        }
        sup.recv_host(WAIT)
            .await
            .context("throughput run stalled")?;
        done += 1;
    }
    let secs = started.elapsed().as_secs_f64();
    let after_count: u64 = sup.list_modules().iter().map(|m| m.messages_received).sum();
    let delivered = (after_count - before) as f64;
    scalars.push(("Exchanges / second".into(), total as f64 / secs, "ex/s"));
    scalars.push(("Messages / second".into(), delivered / secs, "msg/s"));
    scalars.push(("Throughput run duration".into(), secs * 1000.0, "ms"));
    scalars.push(("Messages delivered in run".into(), delivered, "msgs"));

    phase("idle");
    tokio::time::sleep(Duration::from_millis(300)).await;
    let throughput_end = clock.elapsed().as_millis();
    sup.stop_module("ping", Duration::from_secs(2)).await?;
    sup.stop_module("pong", Duration::from_secs(2)).await?;
    sampler.abort();
    let (rss_kb, peak_rss_kb, cpu_ms, threads) = proc_stats();
    let modules: Vec<String> = sup
        .list_modules()
        .iter()
        .map(|m| {
            format!(
                "{{\"id\":{},\"state\":{},\"received\":{},\"sent\":{},\"busy_us\":{},\"memory_bytes\":{},\"peak_memory_bytes\":{},\"wasm_bytes\":{}}}",
                json_str(&m.id),
                json_str(&format!("{:?}", m.state)),
                m.messages_received,
                m.messages_sent,
                m.busy_micros,
                m.memory_bytes,
                m.peak_memory_bytes,
                m.wasm_bytes
            )
        })
        .collect();

    let mut json = String::new();
    let generated = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    let cpus = std::thread::available_parallelism().map_or(0, |n| n.get());
    write!(
        json,
        "{{\"meta\":{{\"generated_unix\":{generated},\"os\":{},\"arch\":{},\"cpus\":{cpus},\"epoch_ms\":{epoch_ms}}},\"series\":[",
        json_str(std::env::consts::OS),
        json_str(std::env::consts::ARCH),
    )?;
    let items: Vec<String> = series
        .iter()
        .map(|s| {
            format!(
                "{{\"id\":{},\"group\":{},\"title\":{},\"description\":{},\"samples_us\":{}}}",
                json_str(s.id),
                json_str(s.group),
                json_str(s.title),
                json_str(s.description),
                json_array(&s.samples_us)
            )
        })
        .collect();
    json.push_str(&items.join(","));
    json.push_str("],\"scalars\":[");
    let items: Vec<String> = scalars
        .iter()
        .map(|(n, v, u)| {
            format!(
                "{{\"name\":{},\"value\":{v:.3},\"unit\":{}}}",
                json_str(n),
                json_str(u)
            )
        })
        .collect();
    json.push_str(&items.join(","));
    write!(json, "],\"modules\":[{}]", modules.join(","))?;

    let samples: Vec<String> = timeline
        .lock()
        .unwrap()
        .iter()
        .map(|t| {
            let mods: Vec<String> = t
                .modules
                .iter()
                .map(|(id, busy, mem, state)| {
                    format!("{}:[{busy},{mem},{}]", json_str(id), json_str(state))
                })
                .collect();
            format!(
                "{{\"t\":{},\"rss_kb\":{},\"cpu_ms\":{},\"threads\":{},\"mods\":{{{}}}}}",
                t.t_ms,
                t.rss_kb,
                t.cpu_ms,
                t.threads,
                mods.join(",")
            )
        })
        .collect();
    let marks: Vec<String> = phases
        .lock()
        .unwrap()
        .iter()
        .map(|(n, t)| format!("{{\"name\":{},\"t\":{t}}}", json_str(n)))
        .collect();
    write!(
        json,
        ",\"timeline\":[{}],\"phases\":[{}],\"process\":{{\"rss_kb\":{rss_kb},\"peak_rss_kb\":{peak_rss_kb},\"cpu_ms\":{cpu_ms},\"threads\":{threads},\"wall_ms\":{throughput_end}}}}}",
        samples.join(","),
        marks.join(",")
    )?;

    ensure!(
        TEMPLATE.contains("__DATA__"),
        "template has no __DATA__ placeholder"
    );
    if let Some(dir) = out.parent() {
        std::fs::create_dir_all(dir)?;
    }
    std::fs::write(&out, TEMPLATE.replace("__DATA__", &json))?;
    eprintln!("wrote {}", out.display());
    Ok(())
}
