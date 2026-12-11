// Runs latency / responsiveness / throughput experiments against real guest
// artifacts and writes a single interactive HTML report.
//
// usage: experiment [--out report/report.html] [--wasm-dir <dir>]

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
const THROUGHPUT_RUNS: usize = 4;
const THROUGHPUT_WARMUP_EXCHANGES: usize = 100;

struct Series {
    id: String,
    group: &'static str,
    title: String,
    description: &'static str,
    samples_us: Vec<u128>,
    size_bytes: Option<usize>,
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

async fn exchanges(sup: &Supervisor, n: usize, payload: &str) -> Result<Vec<u128>> {
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(exchange(sup, payload).await?.as_micros());
    }
    Ok(out)
}

async fn throughput_exchange(sup: &Supervisor, text: &str, bytes: usize) -> Result<Duration> {
    let started = Instant::now();
    sup.send_to_module(
        "ping",
        Envelope::new(HOST_ID, "ping", "start", text.as_bytes()),
    )
    .await?;
    let done = sup
        .recv_host(WAIT)
        .await
        .context("throughput run stalled")?;
    let expected = format!("count=3;{}!!!", text.to_ascii_uppercase());
    ensure!(
        done.kind == "done" && done.payload == expected.as_bytes(),
        "invalid reply during {bytes}-byte throughput run"
    );
    Ok(started.elapsed())
}

fn throughput_size_order(round: usize, size_count: usize) -> Vec<usize> {
    (0..size_count)
        .map(|offset| (offset + round) % size_count)
        .collect()
}

fn parse_sizes(s: &str) -> Result<Vec<usize>> {
    let mut sizes = Vec::new();
    for part in s.split(',') {
        let size: usize = part
            .trim()
            .parse()
            .with_context(|| format!("invalid message size `{part}`"))?;
        ensure!(
            size > 0 && size <= 1024,
            "message sizes must be between 1 and 1024 bytes"
        );
        ensure!(!sizes.contains(&size), "duplicate message size {size}");
        sizes.push(size);
    }
    ensure!(!sizes.is_empty(), "at least one message size is required");
    Ok(sizes)
}

fn payload_title(size: usize) -> String {
    if size >= 1024 && size.is_multiple_of(1024) {
        format!("{} KiB payload", size / 1024)
    } else {
        format!("{size} B payload")
    }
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
    let mut json_out = None;
    let mut wasm_dir = host::default_wasm_dir();
    let mut sizes = vec![16, 64, 256, 1024];
    let mut iterations = 100usize;
    let mut throughput_exchanges = 1000usize;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--out" => out = args.next().context("--out needs a value")?.into(),
            "--json-out" => {
                json_out = Some(PathBuf::from(
                    args.next().context("--json-out needs a value")?,
                ))
            }
            "--wasm-dir" => wasm_dir = args.next().context("--wasm-dir needs a value")?.into(),
            "--message-sizes" => {
                sizes = parse_sizes(&args.next().context("--message-sizes needs a value")?)?
            }
            "--iterations" => {
                iterations = args.next().context("--iterations needs a value")?.parse()?;
                ensure!(
                    iterations > 0 && iterations <= 10_000,
                    "iterations must be between 1 and 10000"
                );
            }
            "--throughput-exchanges" => {
                throughput_exchanges = args
                    .next()
                    .context("--throughput-exchanges needs a value")?
                    .parse()?;
                ensure!(
                    throughput_exchanges > 0 && throughput_exchanges <= 100_000,
                    "throughput exchanges must be between 1 and 100000"
                );
            }
            other => anyhow::bail!("unknown argument `{other}`"),
        }
    }
    ensure!(!sizes.is_empty(), "at least one message size is required");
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
    let representative = "a".repeat(*sizes.iter().max().expect("message sizes are non-empty"));

    phase("spawn/stop cycles");
    eprintln!("spawn/stop latency");
    let (mut spawn, mut stop) = (Vec::new(), Vec::new());
    for _ in 0..iterations {
        let t = Instant::now();
        sup.spawn_module(ModuleSpec::from_path("tmp", wasm("ping")))
            .await?;
        spawn.push(t.elapsed().as_micros());
        let t = Instant::now();
        sup.stop_module("tmp", Duration::from_secs(2)).await?;
        stop.push(t.elapsed().as_micros());
    }
    series.push(Series {
        id: "spawn".into(),
        group: "lifecycle",
        title: "Module spawn".into(),
        description: "spawn_module: read .wasm, compile, instantiate, register, start task.",
        samples_us: spawn,
        size_bytes: None,
    });
    series.push(Series {
        id: "stop".into(),
        group: "lifecycle",
        title: "Graceful stop".into(),
        description: "stop_module on an idle module, until its task has exited.",
        samples_us: stop,
        size_bytes: None,
    });

    sup.spawn_module(ModuleSpec::from_path("ping", wasm("ping")))
        .await?;
    sup.spawn_module(ModuleSpec::from_path("pong", wasm("pong")))
        .await?;
    exchanges(&sup, 20, &representative).await?; // warm-up

    phase("baseline exchanges");
    eprintln!("baseline round trip");
    let baseline = exchanges(&sup, iterations, &representative).await?;
    series.push(Series {
        id: "roundtrip".into(),
        group: "latency",
        title: format!("Ping-pong ({} B)", representative.len()),
        description: "host -> ping -> pong -> ping -> pong -> ping -> pong -> ping -> host (8 routed messages, 3 round trips).",
        samples_us: baseline.clone(),
        size_bytes: Some(representative.len()),
    });

    phase("payload sizes");
    for bytes in &sizes {
        let text = "a".repeat(*bytes);
        let mut samples = Vec::new();
        for _ in 0..iterations {
            samples.push(exchange(&sup, &text).await?.as_micros());
        }
        series.push(Series {
            id: format!("payload_{bytes}"),
            group: "payload",
            title: payload_title(*bytes),
            description: "Full ping-pong exchange (8 routed messages) carrying this payload size; each hop copies it through host and guest memory.",
            samples_us: samples,
            size_bytes: Some(*bytes),
        });
    }

    phase("kill loop");
    eprintln!("kill latency + responsiveness");
    let mut kill = Vec::new();
    for _ in 0..iterations {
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
        id: "kill".into(),
        group: "lifecycle",
        title: "Preemptive kill".into(),
        description: "kill_module on a module spinning in an infinite loop (50 ms into its call).",
        samples_us: kill,
        size_bytes: None,
    });

    phase("peers while hang spins");
    sup.spawn_module(ModuleSpec::from_path("hang", wasm("hang")))
        .await?;
    sup.send_to_module("hang", Envelope::new(HOST_ID, "hang", "work", Vec::new()))
        .await?;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let during = exchanges(&sup, iterations, &representative).await?;
    sup.kill_module("hang").await?;
    phase("peers after kill");
    let after = exchanges(&sup, iterations, &representative).await?;
    for (id, title, description, samples) in [
        (
            "resp_before",
            format!("Before hang ({} B)", representative.len()),
            "Peer exchange latency with no runaway module.",
            baseline,
        ),
        (
            "resp_during",
            format!("During hang ({} B)", representative.len()),
            "Peer exchange latency while `hang` spins in an infinite loop.",
            during,
        ),
        (
            "resp_after",
            format!("After kill ({} B)", representative.len()),
            "Peer exchange latency after `hang` was killed.",
            after,
        ),
    ] {
        series.push(Series {
            id: id.into(),
            group: "responsiveness",
            title,
            description,
            samples_us: samples,
            size_bytes: Some(representative.len()),
        });
    }

    phase("throughput by payload size");
    eprintln!("throughput");
    let payloads: Vec<(usize, String)> = sizes
        .iter()
        .map(|bytes| (*bytes, "a".repeat(*bytes)))
        .collect();
    let warmup_exchanges = THROUGHPUT_WARMUP_EXCHANGES.min(throughput_exchanges);
    for (bytes, text) in &payloads {
        for _ in 0..warmup_exchanges {
            throughput_exchange(&sup, text, *bytes).await?;
        }
    }

    let mut samples: Vec<Vec<u128>> = (0..sizes.len())
        .map(|_| Vec::with_capacity(throughput_exchanges * THROUGHPUT_RUNS))
        .collect();
    let mut run_seconds: Vec<Vec<f64>> = (0..sizes.len())
        .map(|_| Vec::with_capacity(THROUGHPUT_RUNS))
        .collect();
    for round in 0..THROUGHPUT_RUNS {
        for size_index in throughput_size_order(round, sizes.len()) {
            let (bytes, text) = &payloads[size_index];
            let before: u64 = sup.list_modules().iter().map(|m| m.messages_received).sum();
            let started = Instant::now();
            for _ in 0..throughput_exchanges {
                samples[size_index]
                    .push(throughput_exchange(&sup, text, *bytes).await?.as_micros());
            }
            run_seconds[size_index].push(started.elapsed().as_secs_f64());
            let after_count: u64 = sup.list_modules().iter().map(|m| m.messages_received).sum();
            let delivered = after_count - before;
            ensure!(
                delivered == (throughput_exchanges * 7) as u64,
                "expected {} module deliveries for {bytes}-byte run, observed {delivered}",
                throughput_exchanges * 7
            );
        }
    }

    for (size_index, bytes) in sizes.iter().enumerate() {
        let total_seconds: f64 = run_seconds[size_index].iter().sum();
        let total_exchanges = (throughput_exchanges * THROUGHPUT_RUNS) as f64;
        let mut run_rates: Vec<f64> = run_seconds[size_index]
            .iter()
            .map(|secs| throughput_exchanges as f64 / secs)
            .collect();
        run_rates.sort_by(f64::total_cmp);
        let delivered = (throughput_exchanges * THROUGHPUT_RUNS * 7) as f64;
        let suffix = format!("({bytes} B)");
        scalars.push((
            format!("Exchanges / second {suffix}"),
            total_exchanges / total_seconds,
            "ex/s",
        ));
        scalars.push((
            format!("Exchanges / second (slowest run) {suffix}"),
            run_rates[0],
            "ex/s",
        ));
        scalars.push((
            format!("Exchanges / second (fastest run) {suffix}"),
            run_rates[THROUGHPUT_RUNS - 1],
            "ex/s",
        ));
        scalars.push((
            format!("Module deliveries / second {suffix}"),
            delivered / total_seconds,
            "msg/s",
        ));
        scalars.push((
            format!("Throughput run duration {suffix}"),
            total_seconds * 1000.0,
            "ms",
        ));
        scalars.push((format!("Module deliveries {suffix}"), delivered, "msgs"));
        series.push(Series {
            id: format!("throughput_{bytes}"),
            group: "throughput",
            title: format!("Throughput samples ({bytes} B)"),
            description: "Individual sequential ping-pong exchange latency samples across four timed runs; each run is warmed up first. The displayed exchange rate is the combined exchanges divided by combined timed duration.",
            samples_us: std::mem::take(&mut samples[size_index]),
            size_bytes: Some(*bytes),
        });
    }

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
        "{{\"meta\":{{\"generated_unix\":{generated},\"os\":{},\"arch\":{},\"cpus\":{cpus},\"epoch_ms\":{epoch_ms},\"iterations\":{iterations},\"throughput_exchanges\":{throughput_exchanges},\"throughput_runs\":{THROUGHPUT_RUNS},\"throughput_warmup_exchanges_per_size\":{warmup_exchanges},\"message_sizes\":[{}]}},\"series\":[",
        json_str(std::env::consts::OS),
        json_str(std::env::consts::ARCH),
        sizes.iter().map(usize::to_string).collect::<Vec<_>>().join(","),
    )?;
    let items: Vec<String> = series
        .iter()
        .map(|s| {
            format!(
                "{{\"id\":{},\"group\":{},\"title\":{},\"description\":{},\"size_bytes\":{},\"samples_us\":{}}}",
                json_str(&s.id),
                json_str(s.group),
                json_str(&s.title),
                json_str(s.description),
                s.size_bytes.map_or_else(|| "null".into(), |n| n.to_string()),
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
    if let Some(json_out) = json_out {
        if let Some(dir) = json_out.parent() {
            std::fs::create_dir_all(dir)?;
        }
        std::fs::write(json_out, json)?;
    }
    eprintln!("wrote {}", out.display());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{parse_sizes, throughput_size_order};

    #[test]
    fn parses_configured_message_sizes() {
        assert_eq!(parse_sizes("16, 128,1024").unwrap(), [16, 128, 1024]);
    }

    #[test]
    fn rejects_invalid_message_sizes() {
        for input in ["", "0", "1025", "16,16", "abc"] {
            assert!(parse_sizes(input).is_err(), "accepted {input:?}");
        }
    }

    #[test]
    fn rotates_throughput_size_order_between_runs() {
        assert_eq!(throughput_size_order(0, 3), [0, 1, 2]);
        assert_eq!(throughput_size_order(1, 3), [1, 2, 0]);
        assert_eq!(throughput_size_order(2, 3), [2, 0, 1]);
    }
}
