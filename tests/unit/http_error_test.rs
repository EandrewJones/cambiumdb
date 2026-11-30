use axum::http::StatusCode;
use axum::response::IntoResponse;
use cambiumdb_server::store::StoreError;
use cambiumdb_server::transport::http::AppError;

fn status_of(err: StoreError) -> StatusCode {
    AppError::from(err).into_response().status()
}

#[test]
fn version_conflict_maps_to_409() {
    let err = StoreError::VersionConflict {
        expected: 1,
        actual: 2,
    };
    assert_eq!(status_of(err), StatusCode::CONFLICT);
}

#[test]
fn contended_maps_to_503() {
    let err = StoreError::Contended {
        path: "a/b.txt".to_string(),
    };
    assert_eq!(status_of(err), StatusCode::SERVICE_UNAVAILABLE);
}
