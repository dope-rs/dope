pub mod clean;
pub mod eof;
pub mod failure;
pub mod plaintext;
pub mod queued;

use std::cell::Cell;

use dope_manifold::client::{
    close,
    session::codec::{self, storage},
};
use dope_test::harness::signals::LocalGate;
use o3::buffer::{self, resident};

use crate::common::manifold::client::{Report, error, switch};

pub struct Terminal<I> {
    pub(crate) input: I,
    pub(crate) audit: Report,
    pub(crate) phase: Cell<u8>,
    pub(crate) commit: LocalGate,
    pub(crate) settled: LocalGate,
    pub(crate) closed: LocalGate,
}

impl<I> Terminal<I> {
    pub fn new(input: I) -> Self {
        Self {
            input,
            audit: Report::default(),
            phase: Cell::new(0),
            commit: LocalGate::new(),
            settled: LocalGate::new(),
            closed: LocalGate::new(),
        }
    }

    fn check_phase(&self, actual: u8, expected: u8) {
        if actual != expected {
            self.audit
                .faults
                .record(error::Error::Switch(switch::Error::Phase {
                    actual,
                    expected,
                }));
        }
    }

    fn prepared(&self) {
        self.check_phase(self.phase.replace(1), 0);
    }

    fn retired(&self, actual: close::Reason, expected: close::Reason, phase: u8) {
        if actual != expected {
            self.audit
                .faults
                .record(error::Error::Switch(switch::Error::Close(actual)));
        }
        self.check_phase(self.phase.get(), phase);
        self.closed.handle().hit();
    }
}

impl<I> AsRef<Report> for Terminal<I> {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}

pub trait Limit {
    const MAX: usize;
}

impl<I: Limit> codec::Codec for Terminal<I> {
    type Staging = codec::staging::Buffered;

    fn staging(&self) -> Result<resident::staging::Plan, resident::staging::Error> {
        resident::staging::Plan::new(1, I::MAX)
    }

    type State<'d> = bool;
    type Storage<S> = S;

    fn state<'d>(&self, _: resident::Budget<'d>) -> bool {
        false
    }

    fn storage<'d, S>(&self, source: S, _: &bool) -> S {
        source
    }

    fn source<S: buffer::raw::Source>(storage: &S) -> &S {
        storage
    }

    fn edit<S>(storage: &mut S) -> storage::Edit<'_, S> {
        storage::Edit::new(storage)
    }
}
