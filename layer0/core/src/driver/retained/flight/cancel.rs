use dope_sys::engine::admit;

use crate::driver::{result::poll, retained::flight};

pub enum Outcome {
    Submitted,
    Queued,
    Completed,
    Deferred,
}

/// Exact rejection of the selected flight before native cancellation commitment.
pub type Failure =
    <crate::Backend as admit::Native>::Error<(flight::raw::Echo, admit::Cause<poll::Cause>)>;

/// Capacity and native-state failures retain different recovery requirements.
pub type Error = admit::Error<Failure>;
