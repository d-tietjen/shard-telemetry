use super::*;

pub(super) async fn enqueue_response(
    sender: &mpsc::Sender<QueuedNativeResponse>,
    response: NativeFrame,
    connection_budget: Arc<Semaphore>,
    global_budget: Arc<Semaphore>,
    reserved_global: Option<OwnedSemaphorePermit>,
    maximum_connection_bytes: usize,
) -> io::Result<()> {
    let response = bounded_response(response, maximum_connection_bytes);
    let bytes = response
        .payload
        .len()
        .saturating_add(NATIVE_FRAME_HEADER_BYTES);
    let bytes = u32::try_from(bytes).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "native response exceeds outbound byte budget",
        )
    })?;
    let connection_bytes = connection_budget
        .acquire_many_owned(bytes)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "native server stopped"))?;
    let global_bytes = match reserved_global {
        Some(permit) => permit,
        None => global_budget
            .acquire_many_owned(bytes)
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "native server stopped"))?,
    };
    sender
        .send(QueuedNativeResponse {
            frame: response,
            _reservation: NativeResponseReservation::Transport {
                _connection_bytes: connection_bytes,
                _global_bytes: global_bytes,
            },
        })
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "native writer stopped"))
}

pub(super) fn bounded_response(
    response: NativeFrame,
    maximum_connection_bytes: usize,
) -> NativeFrame {
    if response
        .payload
        .len()
        .saturating_add(NATIVE_FRAME_HEADER_BYTES)
        <= maximum_connection_bytes
    {
        return response;
    }
    error_frame(
        response.header,
        NativeStatus::TooManyRequests,
        "native response exceeds the configured outbound byte budget",
    )
}

/// Serves multiplexed native connections until `shutdown` resolves.
///
/// Responses may complete out of order and are correlated by the request ID
/// copied from each request frame.
pub async fn serve_native<F>(
    listener: TcpListener,
    store: Arc<DurableTelemetryStore>,
    config: NativeServerConfig,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()>,
{
    let config = config.validate()?;
    let outbound_budget = Arc::new(Semaphore::new(config.max_outbound_bytes_total));
    let inbound_budget = Arc::new(Semaphore::new(config.max_inbound_bytes_total));
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            biased;
            () = &mut shutdown => return Ok(()),
            accepted = listener.accept() => {
                let (socket, peer) = accepted?;
                if config.production.is_some()
                    && !config.allow_insecure_remote
                    && !peer.ip().is_loopback()
                {
                    continue;
                }
                socket.set_nodelay(true)?;
                let store = Arc::clone(&store);
                let config = config.clone();
                let outbound_budget = Arc::clone(&outbound_budget);
                let inbound_budget = Arc::clone(&inbound_budget);
                let connection_permit = match &config.production {
                    Some(runtime) => match runtime.try_native_connection() {
                        Some(permit) => Some(permit),
                        None => continue,
                    },
                    None => None,
                };
                tokio::spawn(async move {
                    let _connection_permit = connection_permit;
                    if let Err(error) = serve_connection(
                        socket,
                        store,
                        config,
                        outbound_budget,
                        inbound_budget,
                    ).await
                        && error.kind() != io::ErrorKind::UnexpectedEof
                        && error.kind() != io::ErrorKind::ConnectionReset
                    {
                        eprintln!("native ShardTelemetry connection failed: {error}");
                    }
                });
            }
        }
    }
}

pub(super) async fn serve_connection(
    socket: TcpStream,
    store: Arc<DurableTelemetryStore>,
    config: NativeServerConfig,
    outbound_budget: Arc<Semaphore>,
    inbound_budget: Arc<Semaphore>,
) -> io::Result<()> {
    let (mut reader, mut writer) = socket.into_split();
    let (responses, mut response_receiver) =
        mpsc::channel::<QueuedNativeResponse>(config.max_in_flight_per_connection);
    let budgeted_runtime = config
        .production
        .as_ref()
        .filter(|runtime| runtime.has_read_memory_budget());
    let (read_responses, mut read_receiver) = match budgeted_runtime {
        Some(_) => {
            // One admitted response and one bounded rejection may wait for the writer.
            let (sender, receiver) = mpsc::channel(2);
            (Some(sender), Some(receiver))
        }
        None => (None, None),
    };
    let read_slot = budgeted_runtime.map(|_| Arc::new(Semaphore::new(1)));
    let write_timeout = config.write_timeout;
    let writer_task = tokio::spawn(async move {
        loop {
            let response = match read_receiver.as_mut() {
                Some(reads) => tokio::select! {
                    biased;
                    Some(response) = response_receiver.recv() => Some(response),
                    Some(response) = reads.recv() => Some(response),
                    else => None,
                },
                None => response_receiver.recv().await,
            };
            let Some(response) = response else { break };
            write_queued_response(&mut writer, response, write_timeout).await?;
        }
        writer.shutdown().await
    });
    let permits = Arc::new(Semaphore::new(config.max_in_flight_per_connection));
    let connection_outbound = Arc::new(Semaphore::new(config.max_outbound_bytes_per_connection));
    let mut authenticated = config.production.is_none();
    let mut columns = false;
    let mut shutdown = config
        .production
        .as_ref()
        .map(|runtime| runtime.lifecycle().subscribe_shutdown());
    let authentication_deadline = config
        .production
        .as_ref()
        .map(|runtime| tokio::time::Instant::now() + runtime.native_auth_timeout());

    loop {
        let mut encoded_header = [0; NATIVE_FRAME_HEADER_BYTES];
        if shutdown.as_ref().is_some_and(|shutdown| *shutdown.borrow()) {
            break;
        }
        let read = reader.read_exact(&mut encoded_header);
        let read_result = match (shutdown.as_mut(), authenticated) {
            (Some(shutdown), false) => tokio::select! {
                biased;
                _ = shutdown.changed() => break,
                _ = tokio::time::sleep_until(authentication_deadline.expect("production deadline")) => break,
                result = read => result,
            },
            (Some(shutdown), true) => tokio::select! {
                biased;
                _ = shutdown.changed() => break,
                result = read => result,
            },
            (None, _) => read.await,
        };
        match read_result {
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(error) => return Err(error),
        }
        let header = NativeFrameHeader::decode(&encoded_header).map_err(invalid_data)?;
        if header.payload_len as usize > config.max_frame_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "native frame exceeds the configured connection limit",
            ));
        }
        if header.opcode == NativeOpcode::ProviderStatus
            && header.payload_len as usize > crate::MAX_PROVIDER_STATUS_REQUEST_BYTES
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "native status request exceeds its fixed byte limit",
            ));
        }
        if let Some(runtime) = budgeted_runtime {
            if authenticated
                && (is_native_query(header.opcode) || header.opcode == NativeOpcode::Ping)
            {
                let transport = read_responses.as_ref().expect("budgeted read responses");
                let slot = read_slot.as_ref().expect("budgeted connection read slot");
                let lease = match admit_budgeted_read(runtime, slot, header, &config) {
                    Ok(lease) => lease,
                    Err(status) => {
                        reject_budgeted_read(
                            &mut reader,
                            transport,
                            encoded_header,
                            header,
                            status,
                            runtime.query_timeout(),
                            &config,
                        )
                        .await?;
                        continue;
                    }
                };
                let mut payload = vec![0; header.payload_len as usize];
                tokio::time::timeout_at(
                    lease.admission.deadline().into(),
                    reader.read_exact(&mut payload),
                )
                .await
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::TimedOut, "native read frame body timed out")
                })??;
                let payload_hash = header
                    .verify_payload_and_hash(&payload)
                    .map_err(invalid_data)?;
                let transport = transport.clone();
                let store = Arc::clone(&store);
                let config = config.clone();
                tokio::spawn(async move {
                    let response = dispatch_request(
                        header,
                        payload,
                        payload_hash,
                        store,
                        &config,
                        Some(&lease),
                    )
                    .await;
                    let maximum = lease.max_response_bytes;
                    let _ = send_read_response(
                        &transport,
                        response,
                        Some(lease),
                        maximum,
                        config.write_timeout,
                    )
                    .await;
                });
                continue;
            }
            if (!authenticated
                || matches!(
                    header.opcode,
                    NativeOpcode::Authenticate | NativeOpcode::Describe
                ))
                && header.payload_len > 4_096
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "native control frame exceeds its fixed byte limit",
                ));
            }
        }
        let inbound_permit = if header.payload_len == 0 {
            None
        } else {
            Some(
                Arc::clone(&inbound_budget)
                    .try_acquire_many_owned(header.payload_len)
                    .map_err(|_| {
                        io::Error::new(
                            io::ErrorKind::WouldBlock,
                            "native inbound byte budget is exhausted",
                        )
                    })?,
            )
        };
        let mut payload = vec![0; header.payload_len as usize];
        if !authenticated {
            match shutdown.as_mut() {
                Some(shutdown) => tokio::select! {
                    biased;
                    _ = shutdown.changed() => break,
                    _ = tokio::time::sleep_until(authentication_deadline.expect("production deadline")) => break,
                    result = reader.read_exact(&mut payload) => { result?; }
                },
                None => reader.read_exact(&mut payload).await.map(|_| ())?,
            }
        } else {
            reader.read_exact(&mut payload).await?;
        }
        let payload_hash = header
            .verify_payload_and_hash(&payload)
            .map_err(invalid_data)?;
        if !authenticated {
            let response = authenticate_frame(header, &payload, &config);
            authenticated = response.header.status == NativeStatus::Ok;
            enqueue_response(
                &responses,
                response,
                Arc::clone(&connection_outbound),
                Arc::clone(&outbound_budget),
                None,
                config.max_outbound_bytes_per_connection,
            )
            .await?;
            if !authenticated {
                break;
            }
            continue;
        }
        let permit = Arc::clone(&permits)
            .acquire_owned()
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "native server stopped"))?;
        // A successful explicit offer applies only to this authenticated
        // socket. Bind it before accepting the next header, even if a peer
        // pipelines its requests.
        if header.opcode == NativeOpcode::Describe && payload == compact::PROBE {
            let response = dispatch_request(
                header,
                payload,
                payload_hash,
                Arc::clone(&store),
                &config,
                None,
            )
            .await;
            let response = bounded_response(response, config.max_outbound_bytes_per_connection);
            columns = response.header.status == NativeStatus::Ok
                && response.payload.starts_with(compact::OFFER);
            enqueue_response(
                &responses,
                response,
                Arc::clone(&connection_outbound),
                Arc::clone(&outbound_budget),
                None,
                config.max_outbound_bytes_per_connection,
            )
            .await?;
            continue;
        }
        let expansion =
            if header.opcode == NativeOpcode::Append && payload.starts_with(compact::MAGIC) {
                match reserve_columns(columns, header, &payload, &config, &store, &inbound_budget) {
                    Ok(permit) => Some(permit),
                    Err(frame) => {
                        enqueue_response(
                            &responses,
                            frame,
                            Arc::clone(&connection_outbound),
                            Arc::clone(&outbound_budget),
                            None,
                            config.max_outbound_bytes_per_connection,
                        )
                        .await?;
                        continue;
                    }
                }
            } else {
                None
            };
        let responses = responses.clone();
        let store = Arc::clone(&store);
        let request_config = config.clone();
        let connection_outbound = Arc::clone(&connection_outbound);
        let outbound_budget = Arc::clone(&outbound_budget);
        tokio::spawn(async move {
            let _inbound_permit = inbound_permit;
            let _expansion = expansion;
            // Reserve a whole per-connection response window before executing
            // a query. This bounds work whose exact encoded result size is not
            // known until after stripe execution completes.
            let query_outbound = if is_native_query(header.opcode) {
                match outbound_budget
                    .clone()
                    .acquire_many_owned(request_config.max_outbound_bytes_per_connection as u32)
                    .await
                {
                    Ok(permit) => Some(permit),
                    Err(_) => return,
                }
            } else {
                None
            };
            let response =
                dispatch_request(header, payload, payload_hash, store, &request_config, None).await;
            let _ = enqueue_response(
                &responses,
                response,
                connection_outbound,
                outbound_budget,
                query_outbound,
                request_config.max_outbound_bytes_per_connection,
            )
            .await;
            drop(permit);
        });
    }

    drop(responses);
    drop(read_responses);
    writer_task
        .await
        .map_err(|error| io::Error::other(format!("native writer task failed: {error}")))?
}

fn reserve_columns(
    negotiated: bool,
    header: NativeFrameHeader,
    payload: &[u8],
    config: &NativeServerConfig,
    store: &DurableTelemetryStore,
    inbound: &Arc<Semaphore>,
) -> Result<OwnedSemaphorePermit, NativeFrame> {
    if !negotiated {
        return Err(error_frame(
            header,
            NativeStatus::Unsupported,
            "log columns require negotiation",
        ));
    }
    let invalid = |e: crate::NativeProtocolError| {
        error_frame(header, NativeStatus::BadRequest, &e.to_string())
    };
    let page = compact::ColumnBatch::parse(payload).map_err(invalid)?;
    if config
        .production
        .as_ref()
        .is_some_and(|runtime| runtime.tenant() != page.tenant)
    {
        return Err(error_frame(
            header,
            NativeStatus::Unauthorized,
            "column tenant mismatch",
        ));
    }
    if page.partition >= store.telemetry_partition_count() {
        return Err(error_frame(
            header,
            NativeStatus::BadRequest,
            "invalid column partition",
        ));
    }
    let work = page.charge(config.log_allowance(store)).map_err(invalid)?;
    Arc::clone(inbound)
        .try_acquire_many_owned(work as u32)
        .map_err(|_| {
            error_frame(
                header,
                NativeStatus::TooManyRequests,
                "column expansion allowance exhausted",
            )
        })
}

async fn dispatch_request(
    header: NativeFrameHeader,
    payload: Vec<u8>,
    payload_hash: blake3::Hash,
    store: Arc<DurableTelemetryStore>,
    config: &NativeServerConfig,
    read: Option<&BudgetedNativeRead>,
) -> NativeFrame {
    if header.is_response || header.status != NativeStatus::Ok {
        return error_frame(
            header,
            NativeStatus::BadRequest,
            "clients must send request frames with status OK",
        );
    }
    dispatch(header, payload, payload_hash, store, config, read).await
}

pub(super) fn admit_budgeted_read(
    runtime: &ProductionRuntime,
    slot: &Arc<Semaphore>,
    header: NativeFrameHeader,
    config: &NativeServerConfig,
) -> Result<BudgetedNativeRead, NativeStatus> {
    let connection_slot = Arc::clone(slot).try_acquire_owned().map_err(|_| {
        runtime.reject();
        NativeStatus::TooManyRequests
    })?;
    let admission = runtime
        .try_budgeted_read()
        .ok_or_else(|| query_refusal_status(runtime))?;
    let input = header.payload_len as usize;
    // Ping transfers the same allocation into its response. Other operations
    // leave room for their input beside the response while decoding.
    let available_output = if header.opcode == NativeOpcode::Ping {
        admission.reserved_bytes()
    } else {
        admission.reserved_bytes().saturating_sub(input)
    };
    let max_response_bytes = available_output.min(config.max_outbound_bytes_per_connection);
    let minimum_response = if header.opcode == NativeOpcode::Ping {
        NATIVE_FRAME_HEADER_BYTES.saturating_add(input)
    } else {
        NATIVE_FRAME_HEADER_BYTES
    };
    if max_response_bytes < minimum_response {
        runtime.reject();
        return Err(NativeStatus::TooManyRequests);
    }
    Ok(BudgetedNativeRead {
        admission,
        _connection_slot: connection_slot,
        max_response_bytes,
    })
}

async fn reject_budgeted_read(
    reader: &mut tokio::net::tcp::OwnedReadHalf,
    sender: &mpsc::Sender<QueuedNativeResponse>,
    encoded_header: [u8; NATIVE_FRAME_HEADER_BYTES],
    header: NativeFrameHeader,
    mut status: NativeStatus,
    read_timeout: std::time::Duration,
    config: &NativeServerConfig,
) -> io::Result<()> {
    // Keep multiplexed framing without allocating the refused payload.
    let drain = async {
        let mut remaining = header.payload_len as usize;
        let mut chunk = [0_u8; 4_096];
        let mut hash = blake3::Hasher::new();
        while remaining != 0 {
            let count = remaining.min(chunk.len());
            reader.read_exact(&mut chunk[..count]).await?;
            hash.update(&chunk[..count]);
            remaining -= count;
        }
        if hash.finalize().as_bytes()[..4] != encoded_header[NATIVE_FRAME_HEADER_BYTES - 4..] {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "native frame payload checksum mismatch",
            ));
        }
        Ok(())
    };
    tokio::time::timeout(read_timeout, drain)
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "native refused frame body timed out",
            )
        })??;
    let message = if header.is_response || header.status != NativeStatus::Ok {
        status = NativeStatus::BadRequest;
        "clients must send request frames with status OK"
    } else if status == NativeStatus::Unavailable {
        "native query service is unavailable"
    } else {
        "native read capacity exceeded"
    };
    let frame = error_frame(header, status, message);
    send_read_response(
        sender,
        frame,
        None,
        config.max_outbound_bytes_per_connection,
        config.write_timeout,
    )
    .await
}

pub(super) async fn send_read_response(
    sender: &mpsc::Sender<QueuedNativeResponse>,
    frame: NativeFrame,
    lease: Option<BudgetedNativeRead>,
    max_response_bytes: usize,
    timeout: std::time::Duration,
) -> io::Result<()> {
    let frame = bounded_read_response(frame, max_response_bytes);
    tokio::time::timeout(
        timeout,
        sender.send(QueuedNativeResponse {
            frame,
            _reservation: NativeResponseReservation::Read { _lease: lease },
        }),
    )
    .await
    .map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            "native read response queue timed out",
        )
    })?
    .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "native writer stopped"))
}

fn bounded_read_response(frame: NativeFrame, maximum: usize) -> NativeFrame {
    let frame = bounded_response(frame, maximum);
    if frame
        .payload
        .len()
        .saturating_add(NATIVE_FRAME_HEADER_BYTES)
        <= maximum
    {
        return frame;
    }
    NativeFrame::response(
        frame.header.opcode,
        frame.header.request_id,
        frame.header.status,
        Vec::new(),
    )
    .expect("empty native response")
}

pub(super) async fn write_queued_response(
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    response: QueuedNativeResponse,
    timeout: std::time::Duration,
) -> io::Result<()> {
    let write = async {
        writer.write_all(&response.frame.header.encode()).await?;
        writer.write_all(&response.frame.payload).await
    };
    tokio::time::timeout(timeout, write)
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "native response write timed out"))?
}

pub(super) fn authenticate_frame(
    header: NativeFrameHeader,
    payload: &[u8],
    config: &NativeServerConfig,
) -> NativeFrame {
    if header.is_response || header.status != NativeStatus::Ok {
        return error_frame(
            header,
            NativeStatus::BadRequest,
            "authentication must be a request frame with status OK",
        );
    }
    if header.opcode != NativeOpcode::Authenticate {
        if let Some(runtime) = &config.production {
            runtime.record_authentication_failure();
        }
        return error_frame(
            header,
            NativeStatus::Unauthorized,
            "authenticate before sending native operations",
        );
    }
    let Some(runtime) = &config.production else {
        return ok_frame(header, Vec::new());
    };
    let Ok(token) = std::str::from_utf8(payload) else {
        runtime.record_authentication_failure();
        return error_frame(
            header,
            NativeStatus::Unauthorized,
            "native credential is not valid UTF-8",
        );
    };
    if runtime.authenticates(token) {
        ok_frame(header, Vec::new())
    } else {
        error_frame(
            header,
            NativeStatus::Unauthorized,
            "invalid native production credential",
        )
    }
}
