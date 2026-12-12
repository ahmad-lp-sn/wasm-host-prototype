# wasm-host-prototype

Async Wasm micro-service host built on Wasmtime + Tokio. Each guest module runs in its own
Tokio task with an isolated `Store`, memory/table limits and epoch-based preemption; the host
routes messages between modules and supports start, graceful stop and preemptive kill. The
dashboard and benchmark include a configurable signal-ring workload.

```sh
./scripts/build-wasm.sh                       # build guest .wasm artifacts
cargo test --workspace                        # unit + E2E tests
./scripts/verify-e2e-output.sh                # run the demo binary and check its output
```

Guest ABI: import `host.send_message(to_ptr, to_len, kind_ptr, kind_len, payload_ptr, payload_len) -> i32`
(0 ok, -1 unknown recipient, -2 inbox full, -3 inbox closed, -4 bad args); export `memory`,
`alloc(len) -> ptr` and `handle_message(ptr, from_len, kind_len, payload_len) -> i32`, where the
buffer at `ptr` holds `from ++ kind ++ payload`.

## Live experiment dashboard

The React/TypeScript dashboard uses a WebSocket data stream (no periodic HTTP polling) to follow a
continuous signal-ring workload and shows live batch latency, completed
signal trips, host CPU and resident memory, guest linear memory, and per-module counters. It lets
you configure 2–16 identical signal modules, kill/recover an individual module, stop a run, and
keeps recent run records and up to 10,000 telemetry samples in a Docker volume.

```sh
docker compose up --build -d
# Open http://localhost:8080
docker compose logs -f dashboard
docker compose down                 # keeps dashboard-data
```

The host port is explicitly published on `127.0.0.1:8080`; do not change it to a public interface
unless you add appropriate authentication and network controls. Docker builds the host and guest
Wasm artifacts in a builder stage. The named `dashboard-data` volume retains run history and
telemetry across container restarts. To remove the saved data as well as the container, run
`docker compose down -v`.

To run outside Docker, build the guests and start the dashboard directly:

```sh
./scripts/build-wasm.sh
cd dashboard && npm ci && npm run build && cd ..
cargo run --release -p host --bin dashboard
```

The dashboard defaults to `127.0.0.1:8080`, reads guests from the default Wasm target directory,
and saves data under `dashboard-data/`. `DASHBOARD_BIND`, `WASM_DIR`, and `DATA_DIR` can override
those defaults. `DASHBOARD_ASSET_DIR` overrides the frontend asset directory (`dashboard/dist`).
Built frontend assets are required; dependencies are bundled locally rather than fetched from a CDN.
For frontend development, run the Rust dashboard and `cd dashboard && npm run dev`; Vite proxies
the HTTP API and WebSocket stream to the local Rust server.

The browser receives `/api/ws` snapshots, telemetry samples, run changes, completed-batch
measurements, and bounded routing-metadata frames. HTTP remains available for commands, retained
history queries, and exports. Connections reconnect with backoff and resynchronize after stream
gaps. WebSocket upgrades require a matching browser Origin, and the server limits concurrent
connections and disconnects stalled clients. Choose a sample interval between 50 and 10,000 ms
(default 1,000 ms) to trade detail for lower overhead. Sampling runs independently of exchanges and
recovery; the requested interval is not a hard-real-time guarantee. Live views retain up to 2,000
samples, while history queries expose up to 10,000 retained samples within the existing byte budgets.

**Sampling vs. redraw.** Server sampling controls how much data is produced and retained; browser
redraw rates only control painting. While a run is active, the *Refresh & sampling* panel retunes its
metric sample interval (50-10,000 ms) and routing-traffic batch interval (50-1,000 ms) without a
restart via `POST /api/sampling` with `{"sample_interval_ms": 250, "traffic_batch_ms": 100}`
(400 on invalid values, 409 without an active run). The run record keeps the latest values.

WebSocket frames are buffered outside React. Each section (live pulse KPIs, communication graph,
metric charts, batch histogram, routing events, guest and run tables) pulls that buffer on its own
timer and repaints only when its own data changed, so a 50 ms stream never forces 20 repaints per
second. Choose 100 ms-5 s per section (or *Paused* to hold one section), apply one rate to all
sections, or reset defaults (pulse 500 ms, graph 250 ms, charts 1 s, histogram 2 s, events 1 s,
tables 2 s). Settings are saved in browser `localStorage`. Charts apply data-only updates with
update animation disabled below 1 s, keep zoom state, and downsample to 1,200 points per series with
min/max buckets that preserve spikes and gaps. The panel also shows incoming frame and event rates.

Host CPU and resident-memory readings use Linux `/proc`; those process metrics report zero when
running directly on a non-Linux host.

The dashboard includes interactive ECharts metrics and a zoomable React Flow communication graph.
Live traffic shows actual routing observations as **module -> host bus -> destination**, not direct
guest-to-guest delivery. Bus acceptance and destination enqueue are distinct stages; enqueue is not
proof that guest code processed the message. Animation is deliberately slowed for readability.
The separately labeled demo mode explains configuration, starts, forwarding, completion, health
checks, and recovery without claiming its synthetic events are real telemetry.

Routing observations contain metadata only and do not enable payload tracing. The observer retains
at most 1,024 queued events, sends at most 128 observations per traffic frame (every 50 ms by
default, configurable per run), and reports overflow.
Routing totals remain available even when individual observations are dropped. Browser inspection
and animation are bounded too; loss/suppression indicators make high-volume limits visible.
Completed-batch percentiles use the most recent 2,048 actual batch measurements, not repeated
copies of the latest latency. This is batch latency, not individual-hop latency; guest busy time is
wall time spent in guest calls, not a per-guest CPU measurement.

Select retained runs to inspect or compare elapsed-time charts and export JSON/CSV. JSON includes
configuration and retained samples; CSV contains timestamped host and per-module telemetry with
units in column names. Historical files do not retain individual traffic events; older records do
not contain newly introduced latency windows or routing totals. Retention may leave gaps or remove
all samples for an older run, and historical views must not be interpreted as full traffic replay.

Frontend checks: `cd dashboard && npm run typecheck && npm test && npm run build`.
Dashboard and router checks: `cargo test -p host --bin dashboard --lib`.

### Editable run parameters

| Parameter | Valid range | Effect |
|---|---:|---|
| Signal modules | 2-16 (default 3) | Number of identical signal-capable Wasm modules in the ring |
| Payload size | 12-1024 bytes | Opaque payload bytes carried by each signal |
| Payload format | Plain bytes or JSON | JSON mode sends an exact-size `{"data":"..."}` payload |
| Trips per module | 1-1000 (default 3) | Each module originates one signal per trip; each signal visits every other module once and returns to its origin |
| Exchange interval | 10-5000 ms | Delay between workload exchanges |
| Sample interval | 50-10,000 ms (default 1,000) | Requested frequency of independently collected resource/throughput samples; adjustable live |
| Traffic batch interval | 50-1,000 ms (default 50) | How often routing observations are flushed to the WebSocket; adjustable live |
| Auto-stop | 0-1440 minutes | `0` runs until Stop is pressed |
| Guest memory cap | 1-1024 MiB | Wasmtime linear-memory limit per guest |
| Table element cap | 1-100,000 | Maximum elements per Wasm table |
| Health check interval | 1-60 seconds (default 5) | Host heartbeat frequency for each signal module |
| Restart attempts per module | 0-100 (default 3) | Automatic recovery budget; `0` disables restarts |
| Retain message trace | Off by default | Keep up to 4,096 recent routed envelopes within an 8 MiB estimated data budget |
| Epoch interval | 1-1000 ms | Preemption tick interval |
| Guest call timeout | 10-60,000 ms | Maximum execution budget for a guest call |

The host validates settings before creating the sandbox. Telemetry storage is bounded: the
dashboard retains at most 10,000 samples within 8 MiB budgets for serialized data and estimated
in-memory sample data, and keeps at most 100 run records. Oldest telemetry is evicted first.
When the JSONL file exceeds 8 MiB or 10,000 records, streaming compaction keeps the newest
records within 4 MiB and 5,000 records, leaving headroom for new samples. Loading saved history
also uses bounded buffers and compacts oversized files, so existing Docker volumes do not need
to be deleted. An incomplete final record is discarded before new records are appended; malformed
complete records or records larger than 64 KiB produce an explicit error.
The dashboard compiles the signal guest once per run and reuses that compiled module when it
restarts a killed or unhealthy guest, avoiding repeated compilation during recovery.

In-memory message tracing is disabled by default. Enable “Retain recent message trace” for a
dashboard run, or call `Supervisor::set_trace_enabled(true)` in library users that need
`Router::trace()` diagnostics. Enabled traces evict oldest envelopes and retain at most 4,096
entries and an estimated 8 MiB of envelope data; disabling tracing clears the retained messages.
The host's `log!` output goes to stdout and is not stored in memory.

Plain bytes are the default payload format. In JSON mode, the host serializes an object whose
serialized size matches the selected payload size. The signal guest preserves that payload while
parsing and forwarding its signal envelope; the host verifies the payload is unchanged at trip
completion. The signal workload measures routing and envelope serialization, not inner JSON
parsing or compression.

### Experiment and communication diagrams

```mermaid
flowchart LR
    Browser["React dashboard<br/>controls + charts + animated flow"] -->|"localhost HTTP commands"| API["Dashboard API"]
    API -->|"WebSocket telemetry + routing metadata"| Browser
    API --> Supervisor["Tokio supervisor"]
    Supervisor --> Bus["Bounded host event bus"]
    Bus -->|"forwards each signal hop"| Ring["2–16 signal.wasm instances<br/>one isolated Store each"]
    API --> Health["Heartbeat checks + bounded recovery"]
    Health --> Supervisor
    Supervisor --> Sandbox["Wasmtime sandbox<br/>memory/table limits + epoch deadlines"]
    API --> History[("Mounted volume<br/>run history + telemetry")]
```

Each batch starts one signal from every configured module for each configured trip. A signal visits
each other module exactly once, then returns to its origin, which reports the completed trip to the
host. Every guest-to-guest message is first sent to the host bus and then forwarded to its
destination; guests do not route directly to each other. Each guest has its own Wasmtime `Store`
and host-managed bounded inbox.

```mermaid
sequenceDiagram
    participant UI as Dashboard
    participant H as Host Event Bus
    participant A as signal-1
    participant B as signal-2
    participant C as signal-N
    UI->>H: Start(config)
    H->>A: Configure next module and ring size
    H->>B: Configure next module and ring size
    H->>C: Configure next module and ring size
    loop each configured trip
        par one signal per module origin
            H->>A: Start signal
            H->>B: Start signal
            H->>C: Start signal
        end
        A->>H: Signal addressed to next module
        H->>B: Forward signal
        B->>H: Signal addressed to next module
        H->>C: Forward signal
        C->>H: Signal returns to its origin
        H->>A: Forward signal
        A->>H: Report completed trip
    end
    loop health check interval
        H->>A: health_check
        A->>H: health_ok
        H->>B: health_check
        B->>H: health_ok
        H->>C: health_check
        C->>H: health_ok
    end
    UI->>H: Kill guest action
    H->>B: Kill + bounded restart (if enabled)
    H-->>UI: live state, health, restart count, and metrics
```

The diagram's guest Kill actions simulate a crash. The host checks both supervisor state and
heartbeat acknowledgements; an unhealthy module is restarted with bounded exponential backoff.
After the configured retry budget is exhausted the run is marked failed. Set the retry budget to
zero to disable recovery; a dashboard Kill then ends the run rather than leaving a dead module
silently active. Killing or stopping a module drops its Wasmtime store and resets its current guest
linear-memory counter to zero. In-memory traces are separate from Wasm memory and can retain
historical message payloads while enabled; they are disabled by default and bounded when enabled.
Process RSS is a separate Linux allocator metric and can remain at its high-water mark after
memory is freed, so an RSS increase after killing a module does not by itself mean the Wasm store
or logs are retained. Older telemetry files could remain above the compaction threshold when
10,000 large records exceeded 8 MiB, causing repeated whole-file copies and elevated allocator RSS.
The bounded streaming loader and compactor avoid those copies. The benchmark reports repeated
kill/restart RSS deltas without requiring RSS
to fall after every kill.

### Wasm security model and limits

WebAssembly provides a constrained execution format, not a blanket security guarantee. This host
creates a separate Wasmtime `Store` for each guest, limits guest linear memory and tables, and uses
epoch deadlines to interrupt guest calls that exceed their configured budget. The linker currently
exposes only the `host.send_message` import; it does not link WASI filesystem or network APIs.
Modules communicate only through messages routed by the host.

These controls reduce the impact of guest bugs or untrusted guest code, but they do not make a
guest equivalent to a separate operating-system process. Guests still execute inside the host
process; host/runtime vulnerabilities, implementation bugs, resource pressure, and side channels
remain possible. The configurable memory/table/time limits are not a complete CPU, memory, or
system-resource quota. Docker adds another isolation layer but shares the host kernel. Keep the
dashboard local, use trusted Wasmtime/Rust dependencies, avoid mounting sensitive host paths, and
use OS/container resource controls when running untrusted modules. The dashboard does not accept
uploaded Wasm modules.

## Experiment report

`report/report.html` is a self-contained, mobile-friendly interactive report (latency histograms /
CDFs, signal-ring trips, responsiveness during a runaway module, payload scaling, throughput, CPU
and RAM over time, per-module accounting). Open it directly in a browser. Regenerate it with:

```sh
./scripts/build-wasm.sh
cargo run --release -p host --bin experiment   # writes report/report.html (template: report/template.html)
```

### Explore the interactive charts

[Open the interactive experiment report](report/report.html). GitHub's README renderer does not
run JavaScript embedded in HTML, so clone or download the file and open it in a browser to use the
controls. The checked-in report is a saved snapshot; regenerate it with the command above to see
the latest measurements.

| Chart | What it shows | How to explore |
|---|---|---|
| Latency explorer | Latency distribution for signal-ring trips and each lifecycle, payload, and JSON series | Select a series, then switch between histogram, ordered samples, and CDF; toggle log scale |
| Responsiveness | Exchange latency before, during, and after a runaway guest | Compare the three CDF curves |
| Payload scaling | p50 and p99 latency by payload size | Compare plain-byte and JSON series at the same size |
| CPU and memory | Process and per-module resource use over experiment phases | Switch resource tabs and inspect phase-level summaries |
| Measurements | Throughput rates, per-module accounting, and raw values | Compare JSON and byte exchanges/s, or download the raw JSON |


## Configurable benchmark + GitHub Actions artifact

Run locally (sizes must be 12–1024 bytes):

```sh
cargo run --release -p host --bin benchmark -- \
  --message-sizes 16,64,256,1024 \
  --signal-modules 3 \
  --iterations 100 \
  --throughput-exchanges 1000 \
  --out benchmark-output/report.html \
  --json-out benchmark-output/results.json
```

The benchmark measures signal-ring trip latency for each configured size and repeatedly kills,
restarts, and reconfigures one signal module; it verifies that the killed module's current guest
memory returns to zero and reports max/final process RSS deltas. It also retains the ping/pong
baseline, runaway-module responsiveness, and JSON series. The legacy ping/pong workload provides
per-size latency and throughput measurements. Throughput measurements warm up each size (up to 100
exchanges), then run four timed passes in a rotated size order;
the reported exchange rate is the total exchanges divided by total timed duration. A complete
exchange is sequential and routes eight messages (seven guest-module deliveries), so exchanges/s
is not bytes/s. Fixed routing and scheduling costs can dominate at these payload sizes, and the
rate is not expected to scale monotonically with payload size. A single larger-payload rate above
a smaller-payload rate may reflect measurement variation; it does not establish that larger
messages are faster. In particular, the earlier runner used one timed pass in configured order
without per-size throughput warm-up, so its size-to-size comparison was vulnerable to warm-state
and run-order effects. Compare the slowest/fastest run values and repeat the benchmark for stable
comparisons. The largest configured size is used for baseline and responsiveness measurements.
The HTML report is self-contained and phone-friendly. The JSON file contains the same raw samples
and process/module metrics.

The legacy ping/pong report series also runs a JSON workload at the same configured sizes. Its
total serialized JSON payload is exactly the selected size and has the shape `{"data":"…"}`; the
data is deterministic, seeded random-looking text so it is repeatable and avoids
repeated-character payloads. The host serializes the object and parses the final reply, while both
ping/pong guest modules parse and reserialize the unchanged object on every hop. This measures JSON
handling plus routing; it does not measure compression. The signal-ring workload instead carries
its selected payload unchanged through each hop. The 12-byte minimum allows the object to contain
at least one data character.

Each successful run of the **Wasm host benchmark** workflow publishes the interactive report to
[GitHub Pages](https://ahmad-lp-sn.github.io/wasm-host-prototype/); the matching raw results are
available as [`results.json`](https://ahmad-lp-sn.github.io/wasm-host-prototype/results.json).
Each deployment replaces the previous published results. Before the first run, enable Pages in
**Settings → Pages → Build and deployment → Source: GitHub Actions**. The workflow also uploads a
downloadable `wasm-benchmark-<run>-<attempt>` artifact.

Other workflows can call the benchmark as a reusable workflow. To allow it to publish this
repository's Pages site, the caller must grant the deployment permissions:

```yaml
permissions:
  actions: read
  contents: read
  id-token: write
  pages: write

jobs:
  benchmark:
    uses: ahmad-lp-sn/wasm-host-prototype/.github/workflows/benchmark.yml@main
    with:
      message_sizes: "32,128,512,1024"
      iterations: 200
      throughput_exchanges: 2000
      signal_modules: 3
```

Reusable workflows called from a different repository run in the caller's repository context; to
publish there, that repository must enable Pages and grant the same permissions.
