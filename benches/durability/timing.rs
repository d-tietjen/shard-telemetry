//! Isolate time measurements from the counting allocator.
#[cfg(target_os = "linux")]
mod suite;

#[cfg(target_os = "linux")]
fn capture<T>(work: impl FnOnce() -> T) -> (T, Option<[u64; 3]>) {
    (work(), None)
}

#[cfg(target_os = "linux")]
fn main() -> suite::Result<()> {
    suite::main(false)
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("Durability measurements require Linux.");
}
