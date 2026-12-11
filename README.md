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


## Configurable benchmark + GitHub Actions artifact

Run locally (sizes must be 1–1024 bytes):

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

Run the **Wasm host benchmark** workflow from the GitHub Actions tab to download the
`wasm-benchmark-<run>-<attempt>` artifact. Other workflows can call it as a reusable workflow:

```yaml
jobs:
  benchmark:
    uses: ahmad-lp-sn/wasm-host-prototype/.github/workflows/benchmark.yml@main
    with:
      message_sizes: "32,128,512,1024"
      iterations: 200
      throughput_exchanges: 2000
```
