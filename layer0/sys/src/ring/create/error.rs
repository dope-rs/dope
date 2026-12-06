use crate::ring::{create::Cause, layout::Layout};

/// Setup rejection or retained ownership of incomplete mapping cleanup.
#[derive(Debug)]
pub enum Error<S, M, C> {
    Refused(Cause<S, M>),
    Cleanup(C),
}

impl<S, M, C> From<Layout> for Error<S, M, C> {
    fn from(cause: Layout) -> Self {
        Self::Refused(Cause::Layout(cause))
    }
}
