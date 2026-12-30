use super::*;

fn submission(tenant: &str, offset: u64) -> TelemetryResult<IndexedFrameAppend> {
    let source = crate::ingest_pack::prepare_ingest_pack(&[crate::OtlpLogEvent {
        timestamp_unix_nanos: 1_700_000_000_000_000_000 + offset,
        message: Arc::from("frequent log"),
        ..Default::default()
    }])?;
    let mut frames = crate::ingest_pack::decode_indexed_ingest_frames(
        source.payload.into(),
        (!source.transient_context.is_empty()).then_some(source.transient_context.as_slice()),
        1,
    )?;
    assert_eq!(frames.len(), 1);
    frames[0].frame_id = 1 + offset;
    Ok(IndexedFrameAppend {
        tenant: Arc::from(tenant),
        first_offset: LogicalOffset::new(offset),
        last_offset: LogicalOffset::new(offset),
        record_count: 1,
        frames,
        next_checkpoint: None,
    })
}

#[test]
fn plain_mixed_tenant_index_still_obeys_the_decoded_ceiling() -> TelemetryResult<()> {
    let appends = [submission("first", 0)?, submission("second", 1)?];
    let mut limits = crate::NativeQueryWorkLimits::for_fragment(1 << 20, 1);
    let scratch = 1 << 20;
    let plain = best_group(&appends, None, Some((limits, scratch)), None, false, true)?;
    assert!(plain.object_bytes > 0);
    // Repeated headers and a compressible index must not allow the plain
    // fallback to exceed a matched reader's decoded control-object limit.
    limits.max_control_object_bytes = 128;
    assert!(matches!(
        best_group(&appends, None, Some((limits, scratch)), None, false, true),
        Err(TelemetryError::RecordTooLarge)
    ));
    // File writers retain the existing plain-layout fallback.
    assert_eq!(
        best_group(&appends, None, Some((limits, scratch)), None, false, false)?.object_bytes,
        plain.object_bytes
    );
    Ok(())
}

#[test]
fn memory_appends_can_share_a_frame_without_fabricated_checkpoints() -> TelemetryResult<()> {
    let rows = [submission("shop", 0)?, submission("shop", 1)?];
    let limits = crate::NativeQueryWorkLimits::for_fragment(1 << 20, 1);
    assert!(
        group::Groups::default()
            .next(&rows, limits, 1 << 20, false)?
            .is_none()
    );
    let (n, group) = group::Groups::new(true)
        .next(&rows, limits, 1 << 20, false)?
        .expect("one compatible frame");
    assert_eq!(
        (
            n,
            group.first_offset.get(),
            group.last_offset.get(),
            group.record_count
        ),
        (2, 0, 1, 2)
    );
    assert!(group.next_checkpoint.is_none());
    let split = [submission("shop", 0)?, submission("shop", 2)?];
    assert!(
        group::Groups::new(true)
            .next(&split, limits, 1 << 20, false)?
            .is_none()
    );
    Ok(())
}
