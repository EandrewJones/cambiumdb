use tonic_health::pb::health_check_response::ServingStatus;
use tonic_health::pb::health_client::HealthClient;
use tonic_health::pb::HealthCheckRequest;

use super::common;

#[tokio::test]
async fn grpc_health_check_overall_serving() {
    let svc = common::start_service().await;
    let channel = tonic::transport::Channel::from_shared(svc.grpc_addr.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = HealthClient::new(channel);

    let resp = client
        .check(HealthCheckRequest {
            service: String::new(), // empty = overall health
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(resp.status(), ServingStatus::Serving);
}

#[tokio::test]
async fn grpc_health_check_cambiumdb_service_serving() {
    let svc = common::start_service().await;
    let channel = tonic::transport::Channel::from_shared(svc.grpc_addr.clone())
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = HealthClient::new(channel);

    let resp = client
        .check(HealthCheckRequest {
            service: "cambiumdb.v1.CambiumDb".to_string(),
        })
        .await
        .unwrap()
        .into_inner();

    assert_eq!(resp.status(), ServingStatus::Serving);
}
