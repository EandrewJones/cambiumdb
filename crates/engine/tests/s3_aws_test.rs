//! Opt-in: runs the demo walkthrough against real AWS buckets named in
//! `CAMBIUMDB_AWS_TEST_BUCKETS` (comma-separated). Bucket names are never printed.
use cambiumdb_engine::demo;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn walkthrough_on_aws_buckets() {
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
    for (i, b) in buckets.iter().enumerate() {
        let spec = format!("s3:{b}");
        let r = demo::run(&["walkthrough", "--backend", &spec], &mut Vec::new()).await;
        assert!(r.is_ok(), "bucket #{i}: walkthrough failed: {r:?}");
    }
}
