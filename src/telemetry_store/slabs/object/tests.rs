use super::*;

#[test]
fn zero_or_impossible_object_writer_limits_are_refused() {
    let config = S3ObjectStoreConfig {
        bucket: "test".into(),
        prefix: "archive".into(),
        region: Some("us-east-1".into()),
        endpoint: None,
        allow_http: false,
        virtual_hosted_style: false,
    };
    let limits =
        EmbeddedWriterOptions::new(64 << 20, crate::WriterPlacement::Automatic { max_cores: 1 });
    let mut writer = ObjectWriterConfig::new(config, limits);
    assert!(writer.plan().expect("valid").charged_bytes() <= 64 << 20);
    writer.buffers.slab_bytes = usize::MAX;
    assert!(writer.plan().is_err());
    writer.buffers.slab_bytes = 256 << 10;
    writer.max_age = Duration::ZERO;
    assert!(writer.plan().is_err());
}
