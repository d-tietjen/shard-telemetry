//! Signed AWS requests run in the ordinary writer. A private socket gates
//! application receipt consumption and a later stale submission. It never
//! handles S3 traffic. The first writer dies after flush confirms selection.
//! This exercises a single owner per writer. HTTP response loss, in-flight
//! uploads and partial selections remain outside this case.
//!
//! Use the signed roundtrip's disposable bucket settings with a fresh prefix.
//! Run only this case with `cargo test --locked --all-features --test object_writer
//! -- --ignored --exact live_s3::signed_recovery --nocapture --test-threads=1`.
//! Preserve a failed run for reconciliation. Never reuse its prefix.
use super::*;
use std::io::{Read, Write};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, Stdio};

const ID: u128 = (1 << 100) + 71;
pub(super) const FINAL: Submission = Submission::Keyed {
    id: ID,
    generation: 3,
};

fn hold() -> Result<()> {
    std::io::stderr().write_all(b"hold")?;
    let mut release = [0];
    std::io::stdin().read_exact(&mut release)?;
    assert_eq!(release, [1]);
    Ok(())
}

#[test]
#[ignore = "child process of live_s3::signed_recovery"]
fn writer_child() -> Result<()> {
    if env::var("ST_S3_RECOVERY_CHILD").as_deref() != Ok("1") {
        return Err("run live_s3::signed_recovery directly".into());
    }
    assert_eq!(env::current_dir()?, std::fs::canonicalize("/proc/self")?);
    let mut generation = [0];
    let mut timestamp = [0; 8];
    std::io::stdin().read_exact(&mut generation)?;
    let [generation] = generation;
    std::io::stdin().read_exact(&mut timestamp)?;
    let now = u64::from_be_bytes(timestamp);
    let s3 = destination()?;
    let cfg = config(s3.clone());
    let writer = match generation {
        1 => {
            let fixture = Fixture::open(s3)?;
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            assert!(runtime.block_on(fixture.inventory())?.is_empty());
            cfg.open()?
        }
        2 | 3 => cfg.resume()?,
        _ => return Err("unexpected writer generation".into()),
    };
    assert_eq!(writer.generation(), u64::from(generation));
    assert!(writer.plan().charged_bytes() <= 64 << 20);
    match generation {
        1 => {
            let unread = publication(&writer, now)?.submit_with_id(ID)?;
            let status = writer.flush()?;
            assert_eq!((status.confirmed, status.packs), (10, 3));
            assert_eq!((status.pending, status.refused, status.unknown), (0, 0, 0));
            // No wait, try_next or graceful shutdown before SIGKILL.
            hold()?;
            drop(unread);
            return Err("the receipt gate should have ended with process loss".into());
        }
        2 => {
            // Keep this writer idle until its successor has replayed and exited.
            hold()?;
            let stale = publication(&writer, now + 10)?.submit_with_id(ID + 1)?;
            let closed = writer.shutdown();
            let status = closed.wait()?;
            assert_eq!(
                (
                    status.pending,
                    status.unknown,
                    status.confirmed,
                    status.packs
                ),
                (0, 0, 0, 0)
            );
            assert_eq!(status.refused, 10);
            let reports = stale.wait();
            assert_eq!(reports.len(), SIGNALS.len());
            for (signal, rows) in SIGNALS {
                // A stale base can fail before it reaches the selection CAS.
                // Reject unrelated errors such as pack and queue limits.
                let losses = closed.loss_stats(signal).priority_export;
                assert_eq!(losses.publication_failed + losses.fenced, rows);
                let partition = TopicPartition::new(signal.topic_id(), LogicalPartitionId::new(0));
                assert!(reports.iter().any(|r| r.partition == partition
                    && r.rows == rows
                    && matches!(r.outcome, ObjectDisposition::Refused(_))));
            }
        }
        _ => {
            let changed = publication(&writer, now + 10)?.submit_with_id(ID);
            assert!(changed.is_err_and(|error| error.is_bad_request()));
            let replay = publication(&writer, now)?.submit_with_id(ID)?;
            let status = writer.shutdown().wait()?;
            assert_eq!((status.confirmed, status.packs), (10, 0));
            assert_eq!((status.pending, status.refused, status.unknown), (0, 10, 0));
            selected(replay);
            hold()?;
        }
    }
    std::io::stderr().write_all(b"done")?;
    Ok(())
}

// Use a private descriptor pair so no client error, credential or run detail
// reaches test output. A missing child, unexpected output or timeout fails
// closed. Drop also reaps a writer if the parent's S3 inspection fails.
struct Writer {
    process: Child,
    control: UnixStream,
}

impl Drop for Writer {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

impl Writer {
    fn start(generation: u8, now: u64) -> Result<Self> {
        let (control, child) = UnixStream::pair()?;
        control.set_read_timeout(Some(Duration::from_secs(120)))?;
        let process = Command::new(env::current_exe()?)
            .args([
                "--ignored",
                "--exact",
                "live_s3::recovery::writer_child",
                "--nocapture",
            ])
            .current_dir("/proc/self")
            .env("HOME", "/proc/self")
            .env("TMPDIR", "/proc/self")
            .env("ST_S3_RECOVERY_CHILD", "1")
            .stdin(OwnedFd::from(child.try_clone()?))
            .stderr(OwnedFd::from(child))
            .stdout(Stdio::null())
            .spawn()?;
        let mut writer = Self { process, control };
        writer.control.write_all(&[generation])?;
        writer.control.write_all(&now.to_be_bytes())?;
        writer.expect(b"hold")?;
        Ok(writer)
    }

    fn expect(&mut self, marker: &[u8; 4]) -> Result<()> {
        let mut reply = [0; 4];
        if self.control.read_exact(&mut reply).is_err() || &reply != marker {
            return Err("recovery gate failed. Preserve the run prefix for reconciliation".into());
        }
        Ok(())
    }

    fn interrupt(mut self) -> Result<()> {
        self.process.kill()?;
        assert_eq!(self.process.wait()?.signal(), Some(9));
        Ok(())
    }

    fn finish(mut self) -> Result<()> {
        self.control.write_all(&[1])?;
        self.expect(b"done")?;
        assert!(self.process.wait()?.success(), "writer child failed");
        Ok(())
    }
}

fn verify_rotation(before: &Verified, after: &Verified) -> Result<()> {
    if before.archive != after.archive
        || before.digest.is_none()
        || before.digest != after.digest
        || before.fences.iter().zip(&after.fences).any(|(a, b)| a == b)
        || !before.files.keys().eq(after.files.keys())
        || before.files.iter().any(|(key, tag)| {
            let changed = after.files.get(key) != Some(tag);
            changed != key.ends_with("/CURRENT")
        })
    {
        return Err("takeover did not rotate exactly the three original selections".into());
    }
    Ok(())
}

pub(super) fn exercise(
    fixture: &Fixture,
    runtime: &tokio::runtime::Runtime,
    now: u64,
) -> Result<Verified> {
    let first = Writer::start(1, now)?;
    let committed = runtime.block_on(fixture.inspect(Submission::Keyed {
        id: ID,
        generation: 1,
    }))?;
    first.interrupt()?;
    assert!(runtime.block_on(fixture.inventory())? == committed.files);
    eprintln!("Signed S3 commit verified before SIGKILL with the application receipt unread.");

    let stale = Writer::start(2, now)?;
    let resumed = runtime.block_on(fixture.inspect(Submission::Keyed {
        id: ID,
        generation: 2,
    }))?;
    verify_rotation(&committed, &resumed)?;
    Writer::start(3, now)?.finish()?;
    let replayed = runtime.block_on(fixture.inspect(FINAL))?;
    verify_rotation(&resumed, &replayed)?;
    stale.finish()?;
    assert!(runtime.block_on(fixture.inventory())? == replayed.files);
    eprintln!("Two rotations verified. Replay selected zero new packs. Stale submission refused.");
    Ok(replayed)
}
