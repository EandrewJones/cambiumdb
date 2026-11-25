//! Guards the test backend itself: the S3 commit-point design relies on
//! conditional writes being enforced, which LocalStack 3.0 silently ignores.

use crate::common;
use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::primitives::ByteStream;

async fn put(
    client: &aws_sdk_s3::Client,
    key: &str,
    if_none_match: Option<&str>,
    if_match: Option<&str>,
) -> Result<Option<String>, SdkError<aws_sdk_s3::operation::put_object::PutObjectError>> {
    let mut req = client
        .put_object()
        .bucket(common::TEST_BUCKET)
        .key(key)
        .body(ByteStream::from_static(b"x"));
    if let Some(v) = if_none_match {
        req = req.if_none_match(v);
    }
    if let Some(v) = if_match {
        req = req.if_match(v);
    }
    req.send().await.map(|o| o.e_tag().map(str::to_string))
}

fn assert_precondition_failed<T: std::fmt::Debug>(
    result: Result<T, SdkError<aws_sdk_s3::operation::put_object::PutObjectError>>,
) {
    match result {
        Err(e) => assert_eq!(e.raw_response().map(|r| r.status().as_u16()), Some(412)),
        Ok(v) => panic!("expected 412 PreconditionFailed, got Ok({v:?})"),
    }
}

#[tokio::test]
async fn s3_backend_enforces_conditional_puts() {
    let client = common::shared_s3_client().await;
    let key = format!("cond/{}", uuid::Uuid::new_v4());

    let etag = put(&client, &key, Some("*"), None)
        .await
        .expect("first create-only put succeeds")
        .expect("etag returned");

    assert_precondition_failed(put(&client, &key, Some("*"), None).await);
    assert_precondition_failed(put(&client, &key, None, Some("\"deadbeef\"")).await);
    put(&client, &key, None, Some(&etag))
        .await
        .expect("put with matching If-Match succeeds");
}
