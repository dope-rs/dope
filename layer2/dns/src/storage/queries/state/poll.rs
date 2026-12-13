use std::time;

use o3::base::time::{Nanos, Unix};

use crate::lookup::{self, error};

pub(crate) struct Ready<const N: usize> {
    pub(crate) reason: lookup::Reason,
    pub(crate) started_unix_ns: Unix<Nanos>,
    pub(crate) completed_at: time::Instant,
    pub(crate) result: Result<error::Completion<N>, error::Kind>,
}

pub(crate) enum State<const N: usize> {
    Idle,
    Pending(Option<time::Instant>),
    Complete(Ready<N>),
}
