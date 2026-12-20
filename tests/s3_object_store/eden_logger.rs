//! Exercise the public adapter and typed reader through the same contract.
#[path = "eden_logger/contract.rs"]
mod contract;
#[cfg(feature = "fast-telemetry")]
#[path = "eden_logger/correlation.rs"]
mod correlation;
#[path = "eden_logger/severity.rs"]
mod severity;

#[test]
fn local_catalog_recovers_logger_batches_after_restart() {
    let directory = contract::directory();
    contract::run(&directory, None);
    std::fs::remove_dir_all(directory).expect("remove local fixture");
}

#[test]
#[ignore = "requires a disposable S3/MinIO prefix with listing for cleanup"]
fn fresh_s3_reader_recovers_quiet_retried_logger_batches_after_restart() {
    let fixture = super::embedded::Fixture {
        directory: contract::directory(),
        s3: super::contract_config(),
    };
    contract::run(&fixture.directory, Some(fixture.s3.clone()));
}
