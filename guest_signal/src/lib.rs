use std::cell::RefCell;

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

#[derive(Deserialize)]
struct ModuleConfig {
    id: String,
    next: String,
    module_count: u32,
}

#[derive(Deserialize, Serialize)]
struct Signal {
    origin: String,
    trip: u64,
    visits: u32,
    payload: Vec<u8>,
}

#[derive(Deserialize)]
struct StartSignal {
    trip: u64,
    payload: Vec<u8>,
}

#[derive(Serialize)]
struct CompletedTrip {
    origin: String,
    trip: u64,
    payload: Vec<u8>,
}

thread_local! {
    static MODULE_ID: RefCell<String> = const { RefCell::new(String::new()) };
    static NEXT_MODULE: RefCell<String> = const { RefCell::new(String::new()) };
    static MODULE_COUNT: RefCell<u32> = const { RefCell::new(0) };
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
        b"health_check" => send("host", "health_ok", payload),
        b"configure" => {
            let Ok(config) = serde_json::from_slice::<ModuleConfig>(payload) else {
                return -1;
            };
            if config.module_count < 2 || config.id.is_empty() || config.next.is_empty() {
                return -1;
            }
            MODULE_ID.with(|id| *id.borrow_mut() = config.id);
            NEXT_MODULE.with(|next| *next.borrow_mut() = config.next);
            MODULE_COUNT.with(|count| *count.borrow_mut() = config.module_count);
            send("host", "configured", b"")
        }
        b"start" => {
            let Ok(start) = serde_json::from_slice::<StartSignal>(payload) else {
                return -1;
            };
            let signal = Signal {
                origin: MODULE_ID.with(|id| id.borrow().clone()),
                trip: start.trip,
                visits: 0,
                payload: start.payload,
            };
            let Ok(payload) = serde_json::to_vec(&signal) else {
                return -1;
            };
            NEXT_MODULE.with(|next| send(&next.borrow(), "signal", &payload))
        }
        b"signal" => {
            let Ok(mut signal) = serde_json::from_slice::<Signal>(payload) else {
                return -1;
            };
            let own_id = MODULE_ID.with(|id| id.borrow().clone());
            let module_count = MODULE_COUNT.with(|count| *count.borrow());
            if module_count < 2 {
                return -1;
            }
            if signal.origin == own_id {
                if signal.visits != module_count - 1 {
                    return -1;
                }
                let Ok(payload) = serde_json::to_vec(&CompletedTrip {
                    origin: signal.origin,
                    trip: signal.trip,
                    payload: signal.payload,
                }) else {
                    return -1;
                };
                return send("host", "trip_complete", &payload);
            }
            if signal.visits >= module_count - 1 {
                return -1;
            }
            signal.visits += 1;
            let Ok(payload) = serde_json::to_vec(&signal) else {
                return -1;
            };
            NEXT_MODULE.with(|next| send(&next.borrow(), "signal", &payload))
        }
        _ => -1,
    }
}
