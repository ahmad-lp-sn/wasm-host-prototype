//! Guest A: on `start` begins a ping/pong exchange with module `pong`, and after
//! `ROUNDS` replies reports `done` (`count=N;<payload>`) to the host.

use std::cell::Cell;

use serde::{Deserialize, Serialize};

#[link(wasm_import_module = "host")]
extern "C" {
    fn send_message(
        to_ptr: *const u8,
        to_len: usize,
        kind_ptr: *const u8,
        kind_len: usize,
        payload_ptr: *const u8,
        payload_len: usize,
    ) -> i32;
}

const ROUNDS: u32 = 3;

#[derive(Deserialize, Serialize)]
struct JsonPayload {
    data: String,
}

thread_local! {
    static PONGS: Cell<u32> = const { Cell::new(0) };
}

fn send(to: &str, kind: &str, payload: &[u8]) -> i32 {
    // SAFETY: all pointers/lengths describe live slices in linear memory.
    unsafe {
        send_message(
            to.as_ptr(),
            to.len(),
            kind.as_ptr(),
            kind.len(),
            payload.as_ptr(),
            payload.len(),
        )
    }
}

fn json_roundtrip(payload: &[u8]) -> Option<Vec<u8>> {
    let value: JsonPayload = serde_json::from_slice(payload).ok()?;
    serde_json::to_vec(&value).ok()
}

#[no_mangle]
pub extern "C" fn alloc(len: usize) -> *mut u8 {
    Box::into_raw(vec![0u8; len].into_boxed_slice()) as *mut u8
}

#[no_mangle]
pub extern "C" fn handle_message(
    ptr: *mut u8,
    from_len: usize,
    kind_len: usize,
    payload_len: usize,
) -> i32 {
    let total = from_len + kind_len + payload_len;
    // SAFETY: the host wrote `total` bytes into a buffer from `alloc(total)`.
    let buf = unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, total)) };
    let kind = &buf[from_len..from_len + kind_len];
    let payload = &buf[from_len + kind_len..];

    match kind {
        b"start" => {
            PONGS.with(|c| c.set(0));
            send("pong", "ping", payload)
        }
        b"json_start" => {
            PONGS.with(|c| c.set(0));
            let Some(payload) = json_roundtrip(payload) else {
                return -1;
            };
            send("pong", "json_ping", &payload)
        }
        b"pong" => {
            let count = PONGS.with(|c| {
                c.set(c.get() + 1);
                c.get()
            });
            if count < ROUNDS {
                send("pong", "ping", payload)
            } else {
                let mut out = format!("count={count};").into_bytes();
                out.extend_from_slice(payload);
                send("host", "done", &out)
            }
        }
        b"json_pong" => {
            let Some(payload) = json_roundtrip(payload) else {
                return -1;
            };
            let count = PONGS.with(|c| {
                c.set(c.get() + 1);
                c.get()
            });
            if count < ROUNDS {
                send("pong", "json_ping", &payload)
            } else {
                send("host", "json_done", &payload)
            }
        }
        _ => -1,
    }
}
