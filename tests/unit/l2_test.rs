use cambiumdb_server::store::circuit_breaker::CircuitBreaker;
use std::time::Duration;

#[tokio::test]
async fn circuit_breaker_closed_allows_requests() {
    let cb = CircuitBreaker::new(5, Duration::from_secs(30));
    assert!(cb.allow_request());
    assert_eq!(cb.state_name(), "closed");
}

#[tokio::test]
async fn circuit_breaker_opens_after_threshold_failures() {
    let cb = CircuitBreaker::new(5, Duration::from_secs(30));

    // 4 failures should keep it closed
    for _ in 0..4 {
        cb.record_failure();
    }
    assert!(cb.allow_request());
    assert_eq!(cb.state_name(), "closed");

    // 5th failure should open it
    cb.record_failure();
    assert!(cb.is_open());
    assert_eq!(cb.state_name(), "open");
}

#[tokio::test]
async fn circuit_breaker_open_blocks_requests() {
    let cb = CircuitBreaker::new(5, Duration::from_secs(30));

    // Open the circuit
    for _ in 0..5 {
        cb.record_failure();
    }
    assert!(cb.is_open());

    // Should block requests
    assert!(!cb.allow_request());
}

#[tokio::test]
async fn circuit_breaker_half_open_after_timeout() {
    let cb = CircuitBreaker::new(5, Duration::from_millis(50));

    // Open the circuit
    for _ in 0..5 {
        cb.record_failure();
    }
    assert!(cb.is_open());
    assert!(!cb.allow_request());

    // Wait for recovery timeout
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Should transition to half-open and allow one request
    assert!(cb.allow_request());
    assert_eq!(cb.state_name(), "half-open");
}

#[tokio::test]
async fn circuit_breaker_half_open_success_closes() {
    let cb = CircuitBreaker::new(5, Duration::from_millis(50));

    // Open the circuit
    for _ in 0..5 {
        cb.record_failure();
    }

    // Wait for recovery timeout
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Transition to half-open
    assert!(cb.allow_request());
    assert_eq!(cb.state_name(), "half-open");

    // Success should close it
    cb.record_success();
    assert_eq!(cb.state_name(), "closed");
    assert!(cb.allow_request());
}

#[tokio::test]
async fn circuit_breaker_half_open_failure_reopens() {
    let cb = CircuitBreaker::new(5, Duration::from_millis(50));

    // Open the circuit
    for _ in 0..5 {
        cb.record_failure();
    }

    // Wait for recovery timeout
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Transition to half-open
    assert!(cb.allow_request());
    assert_eq!(cb.state_name(), "half-open");

    // Failure should reopen it
    cb.record_failure();
    assert_eq!(cb.state_name(), "open");
    assert!(cb.is_open());
}
