//! How `put_conditional` recognises a lost conditional write.

use cambiumdb_server::store::l3::is_precondition_failure;

#[test]
fn http_412_is_a_precondition_failure() {
    assert!(is_precondition_failure(412, None));
}

#[test]
fn conditional_request_conflict_is_a_precondition_failure() {
    assert!(is_precondition_failure(
        409,
        Some("ConditionalRequestConflict")
    ));
}

#[test]
fn other_409_is_not_a_precondition_failure() {
    assert!(!is_precondition_failure(409, Some("Other")));
}

#[test]
fn server_error_is_not_a_precondition_failure() {
    assert!(!is_precondition_failure(500, None));
}
