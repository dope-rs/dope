use dope_fiber::{ask, time};
use dope_manifold::desk;

#[derive(Debug, PartialEq, Eq)]
pub enum Bad {
    Miss(desk::Miss),
    Late,
    Full(usize),
    Size,
    View,
    End,
    Note,
    Open(Option<desk::Miss>),
}

impl From<time::Elapsed> for Bad {
    fn from(_: time::Elapsed) -> Self {
        Self::Late
    }
}

impl From<ask::Full> for Bad {
    fn from(full: ask::Full) -> Self {
        Self::Full(full.0)
    }
}

impl From<desk::Miss> for Bad {
    fn from(miss: desk::Miss) -> Self {
        Self::Miss(miss)
    }
}
