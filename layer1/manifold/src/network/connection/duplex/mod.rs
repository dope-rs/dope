use std::mem;

mod ops;
pub(crate) mod receive;
pub(crate) mod sending;
pub(crate) mod state;

use dope_core::{
    driver::{
        receive::{Absent, Registration, Stale},
        schedule::ready,
    },
    io::fd::handles,
};
pub(in crate::network::connection) use ops::Shutdown;
pub(crate) use receive::Rearm;

use crate::network::connection::setup;
use crate::network::wire::receive::{discard, mode};

pub struct Duplex<'d, D: discard::Policy = mode::Disabled>
{
    pub(crate) operations: ops::State<'d>,
    pub(crate) discard: D::State,
    pub(crate) establish: setup::Setup<'d>,
}

impl<'d, D: discard::Policy> Duplex<'d, D> {
    pub(in crate::network::connection) fn settle_probe(&mut self) -> Result<(), Stale> {
        match Registration::try_acquire(self.ready_handle().target()) {
            Ok(reg) => {
                let result = reg.cancel();
                self.operations.recv.exhaustion().settle_probe();
                result
            }
            Err(Absent) => {
                self.operations.recv.exhaustion().cancel();
                Ok(())
            }
        }
    }

    pub(in crate::network::connection) fn new(setup: setup::Setup<'d>) -> Self {
        Self {
            operations: ops::State::new(),
            discard: D::STATE,
            establish: setup,
        }
    }

    pub(in crate::network::connection) fn fd(&self) -> Option<&handles::Descriptor<'d>> {
        self.establish.fd()
    }

    pub(in crate::network) fn ready_handle(&self) -> ready::Handle<'d> {
        self.establish.ready_handle()
    }
}

const _: () = {
    let setup = mem::size_of::<setup::Setup<'_>>();
    let disabled = mem::size_of::<ops::State<'_>>()
        + mem::size_of::<<mode::Disabled as discard::Policy>::State>()
        + setup;
    let align = mem::align_of::<Duplex<'_>>();
    assert!(mem::size_of::<Duplex<'_>>() == disabled.div_ceil(align) * align);

    let enabled = mem::size_of::<ops::State<'_>>()
        + mem::size_of::<<mode::Enabled as discard::Policy>::State>()
        + setup;
    let align = mem::align_of::<Duplex<'_, mode::Enabled>>();
    assert!(mem::size_of::<Duplex<'_, mode::Enabled>>() == enabled.div_ceil(align) * align);

};
