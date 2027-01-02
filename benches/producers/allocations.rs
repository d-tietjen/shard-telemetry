//! Count allocations on worker threads in a separate process.

mod suite;

#[cfg(target_os = "linux")]
fn capture(work: impl FnOnce() -> suite::BResult<()>) -> suite::BResult<Option<(u64, u64, u64)>> {
    let mut result = Ok(());
    let info = allocation_counter::measure(|| result = work());
    result?;
    Ok(Some((info.count_total, info.bytes_total, info.bytes_max)))
}

fn main() -> suite::BResult<()> {
    suite::main()
}
