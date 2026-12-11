//! Runaway guest: never returns from `handle_message`, never yields.

#[no_mangle]
pub extern "C" fn alloc(len: usize) -> *mut u8 {
    Box::into_raw(vec![0u8; len].into_boxed_slice()) as *mut u8
}

#[no_mangle]
pub extern "C" fn handle_message(
    _ptr: *mut u8,
    _from_len: usize,
    _kind_len: usize,
    _payload_len: usize,
) -> i32 {
    let mut n: u64 = 0;
    loop {
        n = std::hint::black_box(n.wrapping_add(1));
    }
}
