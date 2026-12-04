pub mod common;

use common::retry::{Case, Error};
use std::mem;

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
            let leaf = match &failure {
                Error::Session { result, events } => {
                    let body = match result.as_ref() {
                        Ok(output) => Some(output),
                        Err(error) => error.output(),
                    };
                    events
                        .first()
                        .or_else(|| body?.as_ref().err())
                        .unwrap_or(&failure)
                }
                error => error,
            };
            let cause = match leaf {
                Error::Drive(cause) => format!("driver {cause:?}"),
                Error::Wait(stage, cause) => format!("{stage:?} {cause:?}"),
                Error::Session { result, .. } => format!(
                    "session {:?}",
                    result.as_ref().as_ref().err().map(|e| e.cause())
                ),
                error => format!("{:?}", mem::discriminant(error)),
            };
            return Err((case, cause));
        }
    }
    Ok(())
}
