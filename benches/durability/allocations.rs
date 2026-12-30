//! Count Rust allocations on the calling thread, outside the timing pass.
#[cfg(target_os = "linux")]
mod suite;

#[cfg(target_os = "linux")]
fn capture<T>(work: impl FnOnce() -> T) -> (T, Option<[u64; 3]>) {
    let mut value = None;
    let info = allocation_counter::measure(|| value = Some(work()));
    (
        value.expect("measurement executes its closure once"),
        Some([info.count_total, info.bytes_total, info.bytes_max]),
    )
}

#[cfg(target_os = "linux")]
fn main() -> suite::Result<()> {
    suite::main(true)
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("Durability measurements require Linux.");
}
