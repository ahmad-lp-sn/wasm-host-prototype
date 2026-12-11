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
