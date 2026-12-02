//! Opt-in: runs the conformance suite against real AWS buckets named in
//! `CAMBIUMDB_AWS_TEST_BUCKETS` (comma-separated). Credentials come from the environment
//! (`S3Config::from_env`). Bucket names are never printed.
use cambiumdb_core::conformance::check;
use cambiumdb_storage::conformance::run_suite;
use cambiumdb_storage::s3::{S3Config, S3Storage};
use std::sync::Arc;

/// Replace the bucket name in any text that may reach an assert or panic message.
fn scrub(text: &str, bucket: &str) -> String {
    text.replace(bucket, "<bucket>")
}

fn payload_text(p: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = p.downcast_ref::<String>() {
        s.clone()
    } else if let Some(s) = p.downcast_ref::<&str>() {
        s.to_string()
    } else {
        "<non-string panic>".into()
    }
}

#[test]
fn scrub_hides_bucket_name() {
    let url = "https://b--usw2-az1--x-s3.s3express-usw2-az1.us-west-2.amazonaws.com/k";
    let out = scrub(&format!("Error performing PUT {url}"), "b--usw2-az1--x-s3");
    assert!(!out.contains("b--usw2-az1--x-s3"), "{out}");
    assert!(out.contains("<bucket>.s3express"), "{out}");
}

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
    // The default hook prints the panic message of `run_suite`'s backend-error assert, which
    // can carry the request URI (and so the bucket). Print it scrubbed instead.
    let names: Vec<String> = buckets.iter().map(|b| b.to_string()).collect();
    std::panic::set_hook(Box::new(move |info| {
        let mut msg = payload_text(info.payload());
        for n in &names {
            msg = scrub(&msg, n);
        }
        eprintln!("panic: {msg}");
    }));
    for (i, b) in buckets.iter().enumerate() {
        let s = S3Storage::new(S3Config::from_env(b)).unwrap_or_else(|e| {
            panic!("bucket #{i}: build failed: {}", scrub(&format!("{e:?}"), b))
        });
        // `run_suite` panics on a backend error with the raw response in the message; run it
        // in a task so the panic can be caught and rethrown scrubbed.
        let prefix = format!("cambiumdb-aws-test/{nanos}/");
        let trace = match tokio::spawn(async move { run_suite(Arc::new(s), &prefix).await }).await {
            Ok(t) => t,
            Err(e) if e.is_panic() => {
                let msg = payload_text(e.into_panic().as_ref());
                panic!("bucket #{i}: suite panicked: {}", scrub(&msg, b));
            }
            Err(e) => panic!("bucket #{i}: suite task failed: {e}"),
        };
        assert!(!trace.is_empty(), "bucket #{i}: empty trace");
        if let Err(v) = check(&trace) {
            panic!(
                "bucket #{i}: conformance violation: {}",
                scrub(&format!("{v:?}"), b)
            );
        }
    }
}
