//! Time the producer without linking the counting allocator.

mod suite;

#[cfg(target_os = "linux")]
fn capture(work: impl FnOnce() -> suite::BResult<()>) -> suite::BResult<Option<(u64, u64, u64)>> {
    work()?;
    Ok(None)
}

fn main() -> suite::BResult<()> {
    suite::main()
}
