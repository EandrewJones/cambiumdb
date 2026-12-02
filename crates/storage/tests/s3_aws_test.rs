//! Opt-in: runs the conformance suite against real AWS buckets named in
//! `CAMBIUMDB_AWS_TEST_BUCKETS` (comma-separated). Credentials come from the environment
//! (`S3Config::from_env`). Bucket names are never printed.
use cambiumdb_core::conformance::check;
use cambiumdb_storage::conformance::run_suite;
use cambiumdb_storage::s3::{S3Config, S3Storage};
use std::sync::Arc;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conformance_suite_on_aws_buckets() {
    let Ok(list) = std::env::var("CAMBIUMDB_AWS_TEST_BUCKETS") else {
        eprintln!("skipped: CAMBIUMDB_AWS_TEST_BUCKETS not set");
        return;
    };
    let buckets: Vec<&str> = list
        .split(',')
        .map(str::trim)
        .filter(|b| !b.is_empty())
        .collect();
    if buckets.is_empty() {
        eprintln!("skipped: CAMBIUMDB_AWS_TEST_BUCKETS not set");
        return;
    }
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    for (i, b) in buckets.iter().enumerate() {
        let s = S3Storage::new(S3Config::from_env(b))
            .unwrap_or_else(|e| panic!("bucket #{i}: build failed: {e:?}"));
        let trace = run_suite(Arc::new(s), &format!("cambiumdb-aws-test/{nanos}/")).await;
        assert!(!trace.is_empty(), "bucket #{i}: empty trace");
        assert_eq!(check(&trace), Ok(()), "bucket #{i}: conformance violation");
    }
}
