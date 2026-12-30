//! Exercise the bounded analytics route in process. Issue a whole wave
//! before consuming any bodies. This makes the admission boundary observable
//! even when a response fits in one frame. Always drain to terminal EOF.
use axum::{
    Router,
    body::Body,
    http::{Request, StatusCode},
};
use futures_util::{TryStreamExt, future::try_join_all};
use shard_telemetry::{
    LokiApiConfig, ProductionRuntime, ServiceLifecycle, SingleTenantConfig,
    single_tenant_loki_router,
};
use std::{sync::atomic::Ordering, time::Instant};
use tokio::runtime::Runtime;
use tower::ServiceExt;

use super::{
    Arc, Args, Case, Result, SLOT, Server, Stages, Store, TENANT, TIMEOUT, Trial,
    answer::Query,
    fixture::{self, ADDITIONAL},
    json,
};

const PATH_KEY: &str = "offline-query-fixture";
const MAX_REPLY: usize = 2 << 20;

struct Service {
    app: Router,
    state: Arc<ProductionRuntime>,
    io: Runtime,
}

enum Reply {
    Complete(Vec<u8>, u64),
    Busy { partial_bytes: usize },
}
type Replies = Vec<Reply>;

impl Service {
    fn start(store: Arc<Store>, args: &Args) -> Result<Self> {
        let lifecycle = Arc::new(ServiceLifecycle::new());
        let config = SingleTenantConfig {
            tenant: TENANT.into(),
            bearer_token: PATH_KEY.into(),
            max_http_in_flight: 17,
            max_ingest_in_flight: 1,
            max_query_in_flight: 16,
            ingest_bytes_per_second: 0,
            ingest_burst_bytes: 0,
            max_tail_subscribers: 1,
            max_native_connections: 1,
            query_timeout: TIMEOUT,
            native_auth_timeout: TIMEOUT,
        };
        let state = Arc::new(
            ProductionRuntime::new(config, lifecycle.clone())?
                .with_read_memory_budget(usize::from(args.slots) * SLOT as usize, SLOT)?,
        );
        let io = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(8)
            .enable_all()
            .build()?;
        let app = single_tenant_loki_router(
            store,
            LokiApiConfig {
                default_tenant: TENANT.into(),
                ..Default::default()
            },
            state.clone(),
            Some(PATH_KEY.into()),
            TIMEOUT,
        )?;
        lifecycle.observe_s3_reads();
        lifecycle.mark_ready();
        Ok(Self { app, state, io })
    }

    fn settle(&self) -> Result<()> {
        let start = Instant::now();
        while self.state.admission_in_flight() != (0, 0, 0, 0, 0) {
            if start.elapsed() >= TIMEOUT {
                return Err("read lease still active".into());
            }
            std::thread::yield_now();
        }
        Ok(())
    }

    fn issue(&self, q: &Query, clients: usize, expected: usize) -> Result<Vec<Body>> {
        let before = self.state.metrics();
        let replies = self.io.block_on(try_join_all((0..clients).map(|_| async {
            let req = Request::get(&q.uri)
                .header("authorization", format!("Bearer {PATH_KEY}"))
                .body(Body::empty())?;
            let response = self.app.clone().oneshot(req).await?;
            match response.status() {
                StatusCode::OK => {
                    Ok::<_, Box<dyn std::error::Error + Send + Sync>>(Some(response.into_body()))
                }
                StatusCode::TOO_MANY_REQUESTS => Ok(None),
                code => Err(format!("unexpected scan response {code}").into()),
            }
        })))?;
        let admitted = replies.into_iter().flatten().collect::<Vec<_>>();
        let metrics = self.state.metrics();
        // A busy stripe can terminate a stream and return its slot before
        // the last request enters. Count actual decisions and live slots.
        if admitted.len() < expected
            || self.state.admission_in_flight().2 > expected
            || metrics.query_requests - before.query_requests != admitted.len() as u64
            || metrics.rejected_requests - before.rejected_requests
                != (clients - admitted.len()) as u64
        {
            return Err(format!(
                "expected at least {expected} admissions, got {} with {metrics:?}",
                admitted.len()
            )
            .into());
        }
        Ok(admitted)
    }

    fn collect(&self, bodies: Vec<Body>, start: Instant) -> Result<Replies> {
        self.io
            .block_on(try_join_all(bodies.into_iter().map(|body| async move {
                let mut stream = body.into_data_stream();
                let mut data = Vec::new();
                loop {
                    let frame = match stream.try_next().await {
                        Ok(Some(frame)) => frame,
                        Ok(None) => break,
                        // The stripe may refuse a read *after* the router issued
                        // headers. Never treat a partial body as a valid result.
                        Err(e)
                            if e.to_string()
                                == "query worker is unavailable: stripe read queue is full" =>
                        {
                            return Ok(Reply::Busy {
                                partial_bytes: data.len(),
                            });
                        }
                        Err(e) => return Err(e.into()),
                    };
                    if frame.len() > MAX_REPLY - data.len() {
                        return Err("reply budget exceeded".into());
                    }
                    data.extend_from_slice(&frame);
                }
                if data.is_empty() {
                    return Err("empty reply".into());
                }
                Ok(Reply::Complete(data, start.elapsed().as_nanos() as u64))
            })))
    }
}

struct Wave {
    replies: Replies,
    headers_ns: u64,
    delivery_ns: u64,
}

fn wave(api: &Service, q: &Query, clients: usize, admit: usize) -> Result<Wave> {
    let start = Instant::now();
    let bodies = api.issue(q, clients, admit)?;
    let headers_ns = start.elapsed().as_nanos() as u64;
    let delivery = Instant::now();
    let replies = api.collect(bodies, start)?;
    let delivery_ns = delivery.elapsed().as_nanos() as u64;
    api.settle()?;
    Ok(Wave {
        replies,
        headers_ns,
        delivery_ns,
    })
}

fn check(
    trial: &mut Trial,
    q: &Query,
    name: &'static str,
    clients: usize,
    slots: usize,
    wave: Wave,
) -> Result<()> {
    let mut latencies = Vec::new();
    let mut bytes = 0;
    let mut partial = 0;
    let admitted = wave.replies.len();
    for reply in wave.replies {
        match reply {
            Reply::Complete(body, elapsed) => {
                q.verify(&body)?;
                bytes += body.len();
                latencies.push(elapsed);
            }
            Reply::Busy { partial_bytes } => partial += partial_bytes,
        }
    }
    if (admitted > 0 && latencies.is_empty()) || latencies.len() > slots {
        return Err("completed reads outside admission bounds".into());
    }
    let busy = admitted - latencies.len();
    trial.details.insert(
        name,
        json!({
            "offered":clients,"completed":latencies.len(),"refused":clients-admitted,
            "stripe_busy":busy, "discarded_bytes":partial,
            "cancelled":0,"settled":clients,"latency_ns":latencies,
            "headers_ns":wave.headers_ns,"delivery_ns":wave.delivery_ns,
            "response_bytes":bytes,"matches_per_query":q.matches()
        }),
    );
    Ok(())
}

fn interrupt(api: &Service, q: &Query, trial: &mut Trial, server: &Server) -> Result<()> {
    server.backend.hold_next_get.store(true, Ordering::Release);
    let release = trial.measure(server, "cancel", 1, || {
        let mut one = api.issue(q, 1, 1)?;
        server.waiting.recv_timeout(TIMEOUT)?;
        let start = Instant::now();
        drop(one.pop().ok_or("missing response to cancel")?);
        server.backend.release.notify_one();
        api.settle()?;
        let elapsed = start.elapsed().as_nanos() as u64;
        api.io.block_on(server.backend.idle())?;
        Ok(elapsed)
    })?;
    trial.details.insert(
        "cancel",
        json!({"offered":1,"completed":0,"cancelled":1,
        "refused":0,"settled":1,"drop_to_idle_ns":release}),
    );
    Ok(())
}

// Start the indexed append with outstanding read leases, then drain both
// sides. The timestamp cutoff excludes the appended suffix from every answer.
fn write(
    api: &Service,
    store: &Store,
    q: &Query,
    trial: &mut Trial,
    server: &Server,
    args: &Args,
    clients: usize,
) -> Result<()> {
    let admit = clients.min(usize::from(args.slots));
    let n = args.rows as usize;
    let events = (n..n + ADDITIONAL).map(fixture::log).collect();
    let (result, stage, held) = trial.measure(server, "writer-wave", 1, || {
        let start = Instant::now();
        let bodies = api.issue(q, clients, admit)?;
        let headers_ns = start.elapsed().as_nanos() as u64;
        std::thread::scope(|scope| -> Result<_> {
            let (ready, go) = std::sync::mpsc::sync_channel(1);
            let task = scope.spawn(move || -> Result<_> {
                let mut stage = Stages::default();
                let held = api.state.admission_in_flight().2;
                ready.send(())?;
                stage.time("writer-indexed", ADDITIONAL, || {
                    fixture::append(store, n, events)
                })?;
                Ok((stage, held))
            });
            go.recv_timeout(TIMEOUT)?;
            let delivery = Instant::now();
            let replies = api.collect(bodies, start)?;
            let delivery_ns = delivery.elapsed().as_nanos() as u64;
            let (stage, held) = task.join().map_err(|_| "writer panicked")??;
            api.settle()?;
            Ok((
                Wave {
                    replies,
                    headers_ns,
                    delivery_ns,
                },
                stage,
                held,
            ))
        })
    })?;
    let delivered = result
        .replies
        .iter()
        .filter(|r| matches!(r, Reply::Complete(..)))
        .count();
    if held > admit || held < delivered {
        return Err("read leases released before concurrent insert".into());
    }
    trial.stages.include(stage)?;
    trial
        .details
        .insert("writer-indexed", json!({"rows":ADDITIONAL,"leases":held}));
    check(trial, q, "writer-wave", clients, admit, result)
}

pub(super) fn run(
    trial: &mut Trial,
    server: &Server,
    store: &Arc<Store>,
    args: &Args,
    case: Case,
) -> Result<()> {
    let api = Service::start(store.clone(), args)?;
    let q = Query::new(case, args.rows as usize);
    if q.matches() == 0 {
        return Err("predicate selected no rows".into());
    }
    let clients = usize::from(args.clients);
    let admitted = clients.min(usize::from(args.slots));
    if case.writing() {
        write(
            &api,
            store,
            &q,
            trial,
            server,
            args,
            if case == Case::Mixed { clients } else { 0 },
        )?;
    } else {
        let phases: &[&str] = if case == Case::Cancel {
            interrupt(&api, &q, trial, server)?;
            &["after-cancel"]
        } else {
            &["first", "repeat"]
        };
        for &name in phases {
            let result =
                trial.measure(server, name, clients, || wave(&api, &q, clients, admitted))?;
            check(trial, &q, name, clients, admitted, result)?;
        }
        if case != Case::Cancel {
            q.direct(trial, server, store)?
        }
    }
    // Reconcile every stream refused under contention outside the timed pair.
    let busy: u64 = trial
        .details
        .values()
        .filter_map(|r| r["stripe_busy"].as_u64())
        .sum();
    for _ in 0..busy {
        let mut single = wave(&api, &q, 1, 1)?;
        let Some(Reply::Complete(body, _)) = single.replies.pop() else {
            return Err("reader did not recover after pressure".into());
        };
        q.verify(&body)?;
    }
    trial.details.insert("recovery", json!({"verified":busy}));
    api.settle()?;
    api.state.lifecycle().begin_draining();
    api.state.lifecycle().request_shutdown();
    Ok(())
}
