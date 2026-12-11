//! Guest B: transforms `ping` payloads (ASCII uppercase + `!`) and replies to the
//! sender with kind `pong`.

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

#[derive(Deserialize, Serialize)]
struct JsonPayload {
    data: String,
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
    let from = &buf[..from_len];
    let kind = &buf[from_len..from_len + kind_len];
    let payload = &buf[from_len + kind_len..];

    match kind {
        b"health_check" => {
            // SAFETY: all pointers/lengths describe live slices in linear memory.
            unsafe {
                send_message(
                    b"host".as_ptr(),
                    4,
                    b"health_ok".as_ptr(),
                    9,
                    payload.as_ptr(),
                    payload.len(),
                )
            }
        }
        b"ping" => {
            let mut reply = payload.to_ascii_uppercase();
            reply.push(b'!');
            // SAFETY: all pointers/lengths describe live slices in linear memory.
            unsafe {
                send_message(
                    from.as_ptr(),
                    from.len(),
                    b"pong".as_ptr(),
                    4,
                    reply.as_ptr(),
                    reply.len(),
                )
            }
        }
        b"json_ping" => {
            let Ok(value) = serde_json::from_slice::<JsonPayload>(payload) else {
                return -1;
            };
            let Ok(reply) = serde_json::to_vec(&value) else {
                return -1;
            };
            // SAFETY: all pointers/lengths describe live slices in linear memory.
            unsafe {
                send_message(
                    from.as_ptr(),
                    from.len(),
                    b"json_pong".as_ptr(),
                    9,
                    reply.as_ptr(),
                    reply.len(),
                )
            }
        }
        _ => -1,
    }
}
