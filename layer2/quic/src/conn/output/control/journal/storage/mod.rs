pub(in crate::conn) mod changes;
pub(in crate::conn::output) mod raw;
mod sealed;

pub(in crate::conn) use sealed::set::Set;

use crate::conn::output::{control::revision, delivery};
use o3::depot::{arena::slab::key::Generation, queue::links};
use std::num::NonZero;

#[derive(Clone, Copy)]
pub(in crate::conn::output::control) enum Status {
    Queued,
    InFlight {
        carriers: NonZero<u16>,
        probe_round: u32,
    },
}

pub(in crate::conn::output::control) struct Slot {
    pub(in crate::conn::output::control) revision: Generation<{ revision::MAX }>,
    pub(in crate::conn::output::control) record: delivery::Control,
    pub(in crate::conn::output::control) status: Status,
    pub(in crate::conn::output::control) hook: links::Hook,
}

impl From<(links::Index, delivery::Control)> for Slot {
    fn from((index, record): (links::Index, delivery::Control)) -> Self {
        Self {
            revision: Generation::MIN,
            record,
            status: Status::Queued,
            hook: links::Hook::new(index),
        }
    }
}

pub(in crate::conn::output::control) struct Flight {
    pub(in crate::conn::output::control) chain: links::raw::Chain,
    pub(in crate::conn::output::control) cursor: Option<links::Index>,
    pub(in crate::conn::output::control) round: u32,
}
