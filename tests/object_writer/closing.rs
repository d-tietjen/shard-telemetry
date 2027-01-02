use super::*;
use shard_telemetry::ObjectWriterCapacity;
use std::sync::mpsc;
use std::time::Instant;

#[derive(Clone, Copy)]
enum Close {
    Drop,
    Shutdown,
    DiscardHandle,
}

pub(super) fn stalled(now: u64) -> Result<()> {
    admission_after_failed_startup()?;
    for action in [Close::Drop, Close::Shutdown, Close::DiscardHandle] {
        close_during_put(now, action)?;
    }
    Ok(())
}

pub(super) fn await_release(capacity: &ObjectWriterCapacity) {
    let start = Instant::now();
    while capacity.charged_bytes() != 0 {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "writer leaked its reservation"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn admission_after_failed_startup() -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let mut cfg = config(server.config.clone());
    let bytes = cfg.plan()?.charged_bytes();
    cfg.capacity = ObjectWriterCapacity::new(bytes - 1);
    assert!(matches!(cfg.clone().open(), Err(e) if !e.is_backend_unavailable()));
    assert_eq!(server.backend.snapshot()?.0.requests, 0);

    cfg.capacity = ObjectWriterCapacity::new(bytes);
    server.backend.offline.store(true, Ordering::Release);
    assert!(cfg.clone().open().is_err());
    assert!(server.backend.snapshot()?.0.requests > 0);
    await_release(&cfg.capacity);
    server.backend.offline.store(false, Ordering::Release);
    cfg.clone().open()?.shutdown().wait()?;

    // Retain both results until the race ends. Even if one open finishes
    // immediately, its reservation must stay live through the other attempt.
    let mut other = cfg.clone();
    other.destination.prefix = "fixture/other".into();
    let start = std::sync::Barrier::new(2);
    let (a, b) = std::thread::scope(|scope| {
        let peer = scope.spawn(|| {
            start.wait();
            other.open()
        });
        start.wait();
        (cfg.clone().resume(), peer.join().expect("admission peer"))
    });
    let (writer, rejected) = match (a, b) {
        (Ok(writer), Err(error)) | (Err(error), Ok(writer)) => (writer, error),
        _ => panic!("one plan must fit the shared budget"),
    };
    assert!(rejected.is_backend_unavailable());
    assert_eq!(cfg.capacity.charged_bytes(), bytes);
    writer.shutdown().wait()?;
    assert_eq!(cfg.capacity.charged_bytes(), 0);
    Ok(())
}

fn close_during_put(now: u64, action: Close) -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior {
        hold_upload: true,
        ..Default::default()
    })?;
    let mut cfg = config(server.config.clone());
    cfg.seal_bytes = 1;
    let bytes = cfg.plan()?.charged_bytes();
    let shared = matches!(action, Close::Shutdown);
    if shared {
        cfg.capacity = ObjectWriterCapacity::new(2 * bytes);
    }
    let writer = cfg.clone().open()?;
    let first = one(&writer, now, 0);
    server.waiting.recv_timeout(Duration::from_secs(5))?;
    let queued = one(&writer, now, 1);
    drop(one(&writer, now, 2));

    // The fixture cannot release the PUT until the host has returned from
    // teardown. Its gate timeout is longer than this failure deadline.
    let (tx, rx) = mpsc::sync_channel(1);
    let caller = std::thread::spawn(move || {
        let observer = match action {
            Close::Drop => {
                drop(writer);
                None
            }
            Close::Shutdown => Some(writer.shutdown()),
            Close::DiscardHandle => {
                drop(writer.shutdown());
                None
            }
        };
        let _ = tx.send(observer);
    });
    let observer = rx.recv_timeout(Duration::from_secs(2))?;
    caller.join().expect("host returned normally");
    if let Some(status) = &observer {
        assert!(status.try_finish()?.is_none());
        assert_eq!(status.stats().pending, 3);
    }
    assert!(matches!(first.try_next(), Err(mpsc::TryRecvError::Empty)));
    assert_eq!(cfg.capacity.charged_bytes(), bytes);

    // Even a fresh capacity group cannot race the stalled destination.
    let requests = server.backend.snapshot()?.0.requests;
    for attempt in [cfg.clone(), config(server.config.clone())] {
        assert!(matches!(attempt.open(), Err(e) if e.is_backend_unavailable()));
    }
    assert_eq!(server.backend.snapshot()?.0.requests, requests);

    let mut next = cfg.clone();
    next.destination.prefix = "fixture/next".into();
    let mut independent = config(server.config.clone());
    independent.destination.prefix = "fixture/independent".into();
    if shared {
        independent.capacity = cfg.capacity.clone();
    }
    let healthy = independent.open()?;
    assert_eq!(
        cfg.capacity.charged_bytes(),
        if shared { 2 * bytes } else { bytes }
    );
    for _ in 0..8 {
        assert!(matches!(next.clone().open(), Err(e) if e.is_backend_unavailable()));
    }
    let separate = one(&healthy, now, 0);
    assert_eq!(healthy.shutdown().wait()?.confirmed, 1);
    confirmed(separate, 0);
    assert_eq!(cfg.capacity.charged_bytes(), bytes);
    assert!(matches!(first.try_next(), Err(mpsc::TryRecvError::Empty)));

    let offline = matches!(action, Close::DiscardHandle);
    server.backend.offline.store(offline, Ordering::Release);
    server.backend.release.notify_one();
    if offline {
        // The blocked payload finishes, but subsequent writes fail. The
        // caller still gets separate terminal outcomes without a drain handle.
        for receipt in [first, queued] {
            let reports = receipt.wait();
            assert_eq!(reports.len(), 1);
            assert!(matches!(reports[0].outcome, ObjectDisposition::Refused(_)));
        }
    } else {
        confirmed(first, 0);
        confirmed(queued, 1);
    }
    await_release(&cfg.capacity);
    if let Some(status) = observer {
        let start = Instant::now();
        let stats = loop {
            if let Some(stats) = status.try_finish()? {
                break stats;
            }
            assert!(
                start.elapsed() < Duration::from_secs(5),
                "missing completion"
            );
            std::thread::yield_now();
        };
        assert_eq!(status.wait()?, stats);
        assert_eq!((stats.confirmed, stats.pending, stats.unknown), (3, 0, 0));
    }
    assert_eq!(
        server.backend.snapshot()?.0.selections,
        if offline { 1 } else { 4 }
    );
    server.backend.offline.store(false, Ordering::Release);
    // A fresh prefix can now consume the retired charge. Its initialized
    // archive can be resumed as soon as the previous writer reports completion.
    next.clone().open()?.shutdown().wait()?;
    next.resume()?.shutdown().wait()?;
    Ok(())
}
