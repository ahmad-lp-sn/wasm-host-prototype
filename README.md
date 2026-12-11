# wasm-host-prototype

Async Wasm micro-service host built on Wasmtime + Tokio. Each guest module runs in its own
Tokio task with an isolated `Store`, memory/table limits and epoch-based preemption; the host
routes messages between modules and supports start, graceful stop and preemptive kill.

```sh
./scripts/build-wasm.sh                       # build guest .wasm artifacts
cargo test --workspace                        # unit + E2E tests
./scripts/verify-e2e-output.sh                # run the demo binary and check its output
```

Guest ABI: import `host.send_message(to_ptr, to_len, kind_ptr, kind_len, payload_ptr, payload_len) -> i32`
(0 ok, -1 unknown recipient, -2 inbox full, -3 inbox closed, -4 bad args); export `memory`,
`alloc(len) -> ptr` and `handle_message(ptr, from_len, kind_len, payload_len) -> i32`, where the
buffer at `ptr` holds `from ++ kind ++ payload`.

## Experiment report

`report/report.html` is a self-contained, mobile-friendly interactive report (latency histograms /
CDFs, responsiveness during a runaway module, payload scaling, throughput, CPU and RAM over time,
per-module accounting). Open it directly in a browser. Regenerate it with:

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
| Latency explorer | Latency distribution for each lifecycle, payload, and JSON series | Select a series, then switch between histogram, ordered samples, and CDF; toggle log scale |
| Responsiveness | Exchange latency before, during, and after a runaway guest | Compare the three CDF curves |
| Payload scaling | p50 and p99 latency by payload size | Compare plain-byte and JSON series at the same size |
| CPU and memory | Process and per-module resource use over experiment phases | Switch resource tabs and inspect phase-level summaries |
| Measurements | Throughput rates, per-module accounting, and raw values | Compare JSON and byte exchanges/s, or download the raw JSON |


## Configurable benchmark + GitHub Actions artifact

Run locally (sizes must be 12–1024 bytes):

```sh
cargo run --release -p host --bin benchmark -- \
  --message-sizes 16,64,256,1024 \
  --iterations 100 \
  --throughput-exchanges 1000 \
  --out benchmark-output/report.html \
  --json-out benchmark-output/results.json
```

Each configured size gets its own latency and throughput measurements. Throughput measurements
warm up each size (up to 100 exchanges), then run four timed passes in a rotated size order;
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

The report also runs a JSON workload at the same configured sizes. Its total serialized JSON
payload is exactly the selected size and has the shape `{"data":"…"}`; the data is deterministic,
seeded random-looking text so it is repeatable and avoids repeated-character payloads. The host
serializes the object and parses the final reply, while both guest modules parse and reserialize
the unchanged object on every hop. This measures JSON handling plus routing; it does not measure
compression. The 12-byte minimum allows the object to contain at least one data character.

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
```

Reusable workflows called from a different repository run in the caller's repository context; to
publish there, that repository must enable Pages and grant the same permissions.
