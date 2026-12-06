pub mod common;

use common::retry::{Case, Error};
use dope::core::executor::session::Shutdown;
use std::{convert::Infallible, mem};

#[test]
fn partial_owner_cancel() {
    assert!(Case::Partial.run().is_ok());
}

#[test]
fn updates_preserve_receive() {
    assert!(Case::Updates.run().is_ok());
}

#[test]
fn negotiation_on_failure() {
    assert!(Case::Failed.run().is_ok());
}

#[test]
fn release_and_close_retry() -> Result<(), (Case, String)> {
    for case in [Case::Released, Case::Close, Case::Full] {
        if let Err(failure) = case.run() {
            let cause = match &failure {
                Error::Drive(cause) => format!("driver {cause:?}"),
                Error::Wait(stage, cause) => format!("{stage:?} {cause:?}"),
                Error::Session(error) => format!("session {:?}", Some(error.cause())),
                Error::Shutdown(shutdown) => format!(
                    "session {:?}",
                    shutdown.as_ref().map(Shutdown::cause::<Infallible>)
                ),
                error => format!("{:?}", mem::discriminant(error)),
            };
            return Err((case, cause));
        }
    }
    Ok(())
}
