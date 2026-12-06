pub mod common;

use common::retry::Case;

#[test]
fn partial_owner_cancel() -> Result<(), (Case, String)> {
    Case::Partial.run()
}

#[test]
fn updates_preserve_receive() -> Result<(), (Case, String)> {
    Case::Updates.run()
}

#[test]
fn negotiation_on_failure() -> Result<(), (Case, String)> {
    Case::Failed.run()
}

#[test]
fn release_and_close_retry() -> Result<(), (Case, String)> {
    for case in [Case::Released, Case::Close, Case::Full] {
        case.run()?;
    }
    Ok(())
}
