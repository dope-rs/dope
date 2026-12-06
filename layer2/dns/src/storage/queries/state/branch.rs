use std::time;

use crate::{lookup::error, query::answer::addr, storage::queries::state};

pub(in crate::storage::queries) enum Branch<A, const N: usize> {
    Active(A),
    Done {
        addresses: addr::Addresses<N>,
        valid_until: time::Instant,
    },
    Empty,
    Failed(error::Kind),
}

impl<const N: usize> Branch<state::Request<'_>, N> {
    pub(in crate::storage::queries) fn is_stream(&self) -> bool {
        match self {
            Self::Active(request) => request.stream().is_some(),
            Self::Done { .. } | Self::Empty | Self::Failed(_) => false,
        }
    }

    pub(in crate::storage::queries) fn deadline(&self) -> Option<time::Instant> {
        match self {
            Self::Active(request) => Some(request.deadline),
            Self::Done { .. } | Self::Empty | Self::Failed(_) => None,
        }
    }
}
