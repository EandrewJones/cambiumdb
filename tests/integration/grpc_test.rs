use cambiumdb_server::transport::grpc::proto::cambium_db_client::CambiumDbClient;
use cambiumdb_server::transport::grpc::proto::{
    DeleteRequest, ExistsRequest, InvalidateRequest, ListRequest, ReadBatchRequest, ReadRequest,
    WarmRequest, WriteBatchRequest, WriteRequest,
};
use tokio_stream::StreamExt;

use super::common;

#[tokio::test]
async fn grpc_write_and_read_roundtrip() {
    let svc = common::start_service().await;
    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    // Write
    let write_resp = client
        .write(WriteRequest {
            path: "grpc/test/hello.txt".to_string(),
            content: b"hello grpc".to_vec().into(),
            content_type: "text/plain".to_string(),
            ttl_seconds: None,
            max_size_bytes: None,
            if_version: None,
            write_mode: 0, // WRITE_THROUGH
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(write_resp.version, 1);

    // Read back
    let read_resp = client
        .read(ReadRequest {
            path: "grpc/test/hello.txt".to_string(),
            no_cache: false,
            max_stale_seconds: None,
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(read_resp.content.as_ref(), b"hello grpc");
    assert_eq!(read_resp.content_type, "text/plain");
    assert_eq!(read_resp.version, 1);
    assert_eq!(read_resp.size, 10);
}

#[tokio::test]
async fn grpc_read_not_found() {
    let svc = common::start_service().await;
    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    let result = client
        .read(ReadRequest {
            path: "grpc/nonexistent/file.txt".to_string(),
            no_cache: false,
            max_stale_seconds: None,
        })
        .await;

    let err = result.unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
}

#[tokio::test]
async fn grpc_version_increments() {
    let svc = common::start_service().await;
    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    // First write
    let resp = client
        .write(WriteRequest {
            path: "grpc/test/versioned.txt".to_string(),
            content: b"v1".to_vec().into(),
            content_type: "text/plain".to_string(),
            ttl_seconds: None,
            max_size_bytes: None,
            if_version: None,
            write_mode: 0,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.version, 1);

    // Second write
    let resp = client
        .write(WriteRequest {
            path: "grpc/test/versioned.txt".to_string(),
            content: b"v2".to_vec().into(),
            content_type: "text/plain".to_string(),
            ttl_seconds: None,
            max_size_bytes: None,
            if_version: None,
            write_mode: 0,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.version, 2);
}

#[tokio::test]
async fn grpc_read_batch_streaming() {
    let svc = common::start_service().await;
    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    // Write 3 files
    for i in 0..3 {
        client
            .write(WriteRequest {
                path: format!("grpc/batch/file{i}.txt"),
                content: format!("content-{i}").into_bytes().into(),
                content_type: "text/plain".to_string(),
                ttl_seconds: None,
                max_size_bytes: None,
                if_version: None,
                write_mode: 0,
            })
            .await
            .unwrap();
    }

    // ReadBatch
    let mut stream = client
        .read_batch(ReadBatchRequest {
            paths: vec![
                "grpc/batch/file0.txt".to_string(),
                "grpc/batch/file1.txt".to_string(),
                "grpc/batch/file2.txt".to_string(),
            ],
            no_cache: false,
        })
        .await
        .unwrap()
        .into_inner();

    let mut items = Vec::new();
    while let Some(item) = stream.next().await {
        items.push(item.unwrap());
    }

    assert_eq!(items.len(), 3);
    for item in &items {
        assert!(item.found);
    }
    assert_eq!(items[0].content.as_ref(), b"content-0");
    assert_eq!(items[1].content.as_ref(), b"content-1");
    assert_eq!(items[2].content.as_ref(), b"content-2");
}

#[tokio::test]
async fn grpc_write_batch() {
    let svc = common::start_service().await;
    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    let resp = client
        .write_batch(WriteBatchRequest {
            writes: vec![
                WriteRequest {
                    path: "grpc/wbatch/a.txt".to_string(),
                    content: b"aaa".to_vec().into(),
                    content_type: "text/plain".to_string(),
                    ttl_seconds: None,
                    max_size_bytes: None,
                    if_version: None,
                    write_mode: 0,
                },
                WriteRequest {
                    path: "grpc/wbatch/b.txt".to_string(),
                    content: b"bbb".to_vec().into(),
                    content_type: "text/plain".to_string(),
                    ttl_seconds: None,
                    max_size_bytes: None,
                    if_version: None,
                    write_mode: 0,
                },
                WriteRequest {
                    path: "grpc/wbatch/c.txt".to_string(),
                    content: b"ccc".to_vec().into(),
                    content_type: "text/plain".to_string(),
                    ttl_seconds: None,
                    max_size_bytes: None,
                    if_version: None,
                    write_mode: 0,
                },
            ],
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(resp.results.len(), 3);
    assert_eq!(resp.results[0].version, 1);
    assert_eq!(resp.results[1].version, 1);
    assert_eq!(resp.results[2].version, 1);
}

#[tokio::test]
async fn grpc_conditional_write_success() {
    let svc = common::start_service().await;
    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    // Initial write
    let resp = client
        .write(WriteRequest {
            path: "grpc/cond/file.txt".to_string(),
            content: b"initial".to_vec().into(),
            content_type: "text/plain".to_string(),
            ttl_seconds: None,
            max_size_bytes: None,
            if_version: None,
            write_mode: 0,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.version, 1);

    // Conditional write with correct version
    let resp = client
        .write(WriteRequest {
            path: "grpc/cond/file.txt".to_string(),
            content: b"updated".to_vec().into(),
            content_type: "text/plain".to_string(),
            ttl_seconds: None,
            max_size_bytes: None,
            if_version: Some(1),
            write_mode: 0,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.version, 2);
}

#[tokio::test]
async fn grpc_conditional_write_conflict() {
    let svc = common::start_service().await;
    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    // Initial write
    client
        .write(WriteRequest {
            path: "grpc/conflict/file.txt".to_string(),
            content: b"initial".to_vec().into(),
            content_type: "text/plain".to_string(),
            ttl_seconds: None,
            max_size_bytes: None,
            if_version: None,
            write_mode: 0,
        })
        .await
        .unwrap();

    // Conditional write with wrong version (expect 99, actual is 1)
    let result = client
        .write(WriteRequest {
            path: "grpc/conflict/file.txt".to_string(),
            content: b"should fail".to_vec().into(),
            content_type: "text/plain".to_string(),
            ttl_seconds: None,
            max_size_bytes: None,
            if_version: Some(99),
            write_mode: 0,
        })
        .await;

    let err = result.unwrap_err();
    assert_eq!(err.code(), tonic::Code::Aborted);
}

#[tokio::test]
async fn grpc_delete_then_read_not_found() {
    let svc = common::start_service().await;
    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    // Write
    client
        .write(WriteRequest {
            path: "grpc/del/file.txt".to_string(),
            content: b"delete me".to_vec().into(),
            content_type: "text/plain".to_string(),
            ttl_seconds: None,
            max_size_bytes: None,
            if_version: None,
            write_mode: 0,
        })
        .await
        .unwrap();

    // Delete
    client
        .delete(DeleteRequest {
            path: "grpc/del/file.txt".to_string(),
        })
        .await
        .unwrap();

    // Read should fail
    let err = client
        .read(ReadRequest {
            path: "grpc/del/file.txt".to_string(),
            no_cache: false,
            max_stale_seconds: None,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
}

#[tokio::test]
async fn grpc_exists_returns_metadata() {
    let svc = common::start_service().await;
    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    client
        .write(WriteRequest {
            path: "grpc/exists/file.txt".to_string(),
            content: b"hello exists".to_vec().into(),
            content_type: "text/plain".to_string(),
            ttl_seconds: None,
            max_size_bytes: None,
            if_version: None,
            write_mode: 0,
        })
        .await
        .unwrap();

    let resp = client
        .exists(ExistsRequest {
            path: "grpc/exists/file.txt".to_string(),
        })
        .await
        .unwrap()
        .into_inner();

    assert!(resp.exists);
    assert_eq!(resp.version, Some(1));
    assert!(resp.size.unwrap() > 0);
    assert!(!resp.content_type.unwrap().is_empty());
    assert!(resp.updated_at.unwrap() > 0);
}

#[tokio::test]
async fn grpc_exists_missing_returns_false() {
    let svc = common::start_service().await;
    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    let resp = client
        .exists(ExistsRequest {
            path: "grpc/exists/nope.txt".to_string(),
        })
        .await
        .unwrap()
        .into_inner();

    assert!(!resp.exists);
    assert!(resp.version.is_none());
    assert!(resp.size.is_none());
    assert!(resp.content_type.is_none());
    assert!(resp.updated_at.is_none());
}

#[tokio::test]
async fn grpc_list_returns_objects() {
    let svc = common::start_service().await;
    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    for i in 0..3 {
        client
            .write(WriteRequest {
                path: format!("grpc/list/file{i}.txt"),
                content: format!("content-{i}").into_bytes().into(),
                content_type: "text/plain".to_string(),
                ttl_seconds: None,
                max_size_bytes: None,
                if_version: None,
                write_mode: 0,
            })
            .await
            .unwrap();
    }

    let resp = client
        .list(ListRequest {
            prefix: "grpc/list/".to_string(),
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(resp.objects.len(), 3);
    for obj in &resp.objects {
        assert!(!obj.path.is_empty());
        assert!(obj.version > 0);
        assert!(obj.size > 0);
    }
}

#[tokio::test]
async fn grpc_invalidate_then_read_from_s3() {
    let svc = common::start_service().await;
    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    // Write (write-through to S3)
    client
        .write(WriteRequest {
            path: "grpc/inv/file.txt".to_string(),
            content: b"cached data".to_vec().into(),
            content_type: "text/plain".to_string(),
            ttl_seconds: None,
            max_size_bytes: None,
            if_version: None,
            write_mode: 0,
        })
        .await
        .unwrap();

    // Invalidate caches
    client
        .invalidate(InvalidateRequest {
            paths: vec!["grpc/inv/file.txt".to_string()],
        })
        .await
        .unwrap();

    // Read should still succeed (falls through to S3)
    let resp = client
        .read(ReadRequest {
            path: "grpc/inv/file.txt".to_string(),
            no_cache: false,
            max_stale_seconds: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.content.as_ref(), b"cached data");
}

#[tokio::test]
async fn grpc_warm_after_invalidate() {
    let svc = common::start_service().await;
    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    client
        .write(WriteRequest {
            path: "grpc/warm/file.txt".to_string(),
            content: b"warm me".to_vec().into(),
            content_type: "text/plain".to_string(),
            ttl_seconds: None,
            max_size_bytes: None,
            if_version: None,
            write_mode: 0,
        })
        .await
        .unwrap();

    client
        .invalidate(InvalidateRequest {
            paths: vec!["grpc/warm/file.txt".to_string()],
        })
        .await
        .unwrap();

    client
        .warm(WarmRequest {
            paths: vec!["grpc/warm/file.txt".to_string()],
        })
        .await
        .unwrap();

    let resp = client
        .read(ReadRequest {
            path: "grpc/warm/file.txt".to_string(),
            no_cache: false,
            max_stale_seconds: None,
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.content.as_ref(), b"warm me");
}

#[tokio::test]
async fn grpc_write_max_size_rejected() {
    let svc = common::start_service().await;
    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    let err = client
        .write(WriteRequest {
            path: "grpc/maxsize/file.txt".to_string(),
            content: b"this is way too large!".to_vec().into(),
            content_type: "text/plain".to_string(),
            ttl_seconds: None,
            max_size_bytes: Some(5),
            if_version: None,
            write_mode: 0,
        })
        .await
        .unwrap_err();

    assert_eq!(err.code(), tonic::Code::InvalidArgument);
    assert!(err.message().contains("exceeds limit"));
}

#[tokio::test]
async fn grpc_read_batch_mixed_found() {
    let svc = common::start_service().await;
    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    // Write 2 of 3 paths
    for path in ["grpc/rbmixed/a.txt", "grpc/rbmixed/b.txt"] {
        client
            .write(WriteRequest {
                path: path.to_string(),
                content: format!("content of {path}").into_bytes().into(),
                content_type: "text/plain".to_string(),
                ttl_seconds: None,
                max_size_bytes: None,
                if_version: None,
                write_mode: 0,
            })
            .await
            .unwrap();
    }

    let mut stream = client
        .read_batch(ReadBatchRequest {
            paths: vec![
                "grpc/rbmixed/a.txt".to_string(),
                "grpc/rbmixed/b.txt".to_string(),
                "grpc/rbmixed/missing.txt".to_string(),
            ],
            no_cache: false,
        })
        .await
        .unwrap()
        .into_inner();

    let mut items = Vec::new();
    while let Some(item) = stream.next().await {
        items.push(item.unwrap());
    }

    assert_eq!(items.len(), 3);
    let found_count = items.iter().filter(|i| i.found).count();
    let missing_count = items.iter().filter(|i| !i.found).count();
    assert_eq!(found_count, 2);
    assert_eq!(missing_count, 1);
}

#[tokio::test]
async fn grpc_write_batch_sequential_versions() {
    let svc = common::start_service().await;
    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    let resp = client
        .write_batch(WriteBatchRequest {
            writes: vec![
                WriteRequest {
                    path: "grpc/wbseq/file.txt".to_string(),
                    content: b"first".to_vec().into(),
                    content_type: "text/plain".to_string(),
                    ttl_seconds: None,
                    max_size_bytes: None,
                    if_version: None,
                    write_mode: 0,
                },
                WriteRequest {
                    path: "grpc/wbseq/file.txt".to_string(),
                    content: b"second".to_vec().into(),
                    content_type: "text/plain".to_string(),
                    ttl_seconds: None,
                    max_size_bytes: None,
                    if_version: None,
                    write_mode: 0,
                },
            ],
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(resp.results.len(), 2);
    assert_eq!(resp.results[0].version, 1);
    assert_eq!(resp.results[1].version, 2);
}

#[tokio::test]
async fn grpc_write_batch_version_conflict() {
    let svc = common::start_service().await;
    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    // Write v1
    client
        .write(WriteRequest {
            path: "grpc/wbconflict/file.txt".to_string(),
            content: b"v1".to_vec().into(),
            content_type: "text/plain".to_string(),
            ttl_seconds: None,
            max_size_bytes: None,
            if_version: None,
            write_mode: 0,
        })
        .await
        .unwrap();

    // Write batch with wrong if_version
    let err = client
        .write_batch(WriteBatchRequest {
            writes: vec![WriteRequest {
                path: "grpc/wbconflict/file.txt".to_string(),
                content: b"should fail".to_vec().into(),
                content_type: "text/plain".to_string(),
                ttl_seconds: None,
                max_size_bytes: None,
                if_version: Some(99),
                write_mode: 0,
            }],
        })
        .await
        .unwrap_err();

    assert_eq!(err.code(), tonic::Code::Aborted);
}

#[tokio::test]
async fn grpc_list_no_matches_returns_empty() {
    let svc = common::start_service().await;
    let mut client = CambiumDbClient::connect(svc.grpc_addr.clone())
        .await
        .unwrap();

    let resp = client
        .list(ListRequest {
            prefix: "grpc/nonexistent-prefix/".to_string(),
        })
        .await
        .unwrap()
        .into_inner();

    assert!(resp.objects.is_empty());
}
