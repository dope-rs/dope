pub mod common;

use common::retry::{Case, run};

#[test]
fn partial_owner_cancel() -> Result<(), Vec<common::native::Error>> {
    run(Case::Partial)
}

#[test]
fn key_updates_preserve_inflight_receive() -> Result<(), Vec<common::native::Error>> {
    run(Case::Updates)
}

#[test]
fn negotiation_survives_failure() -> Result<(), Vec<common::native::Error>> {
    run(Case::Failed)
}

#[test]
fn ciphertext_release_and_close_retry() -> Result<(), Vec<common::native::Error>> {
    for case in [Case::Released, Case::Close, Case::Full] {
        run(case)?;
    }
    Ok(())
}
