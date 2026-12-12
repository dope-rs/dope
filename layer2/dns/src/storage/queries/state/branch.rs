use std::time;

use dope::manifold::service::address::Set;

use crate::{lookup::error, storage::queries::state};

pub(in crate::storage::queries) enum Branch<A, F, const N: usize> {
    Active(A),
    Done(Set<F, N>, time::Instant),
    Empty,
    Failed(error::Kind),
}

impl<F, const N: usize> Branch<state::Request<'_>, F, N> {
    pub(in crate::storage::queries) fn is_stream(&self) -> bool {
        match self {
            Self::Active(request) => request.stream().is_some(),
            Self::Done(..) | Self::Empty | Self::Failed(_) => false,
        }
    }

    pub(in crate::storage::queries) fn deadline(&self) -> Option<time::Instant> {
        match self {
            Self::Active(request) => Some(request.deadline),
            Self::Done(..) | Self::Empty | Self::Failed(_) => None,
        }
    }
}
