pub mod common;

use common::retry::Case;

#[test]
fn partial_owner_cancel() {
    let result = Case::Partial.run();
    assert!(result.is_ok());
}

#[test]
fn updates_preserve_receive() {
    let result = Case::Updates.run();
    assert!(result.is_ok());
}

#[test]
fn negotiation_on_failure() {
    let result = Case::Failed.run();
    assert!(result.is_ok());
}

#[test]
fn release_and_close_retry() {
    for case in [Case::Released, Case::Close, Case::Full] {
        let result = case.run();
        assert!(result.is_ok());
    }
}
