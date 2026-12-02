//! Opt-in: runs the demo walkthrough against real AWS buckets named in
//! `CAMBIUMDB_AWS_TEST_BUCKETS` (comma-separated). Bucket names are never printed.
use cambiumdb_engine::demo;

/// Replace the bucket name in any text that may reach an assert or panic message.
fn scrub(text: &str, bucket: &str) -> String {
    text.replace(bucket, "<bucket>")
}

#[test]
fn scrub_hides_bucket_name() {
    let url = "https://b--usw2-az1--x-s3.s3express-usw2-az1.us-west-2.amazonaws.com/k";
    let out = scrub(&format!("Error performing PUT {url}"), "b--usw2-az1--x-s3");
    assert!(!out.contains("b--usw2-az1--x-s3"), "{out}");
    assert!(out.contains("<bucket>.s3express"), "{out}");
}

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
        if let Err(e) = r {
            panic!("bucket #{i}: walkthrough failed: {}", scrub(&e, b));
        }
    }
}
