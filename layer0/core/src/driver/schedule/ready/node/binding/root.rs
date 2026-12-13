use std::mem;

use o3::mem::Lease;

use crate::driver::schedule::ready::{
    self,
    node::{self, binding},
};

/// Complete root binding that has no unbound representation.
pub struct Root<'d> {
    pub(super) state: Lease<binding::State<'d>>,
}

impl<'d> Root<'d> {
    pub fn parent(&self) -> ready::Target<'d> {
        ready::Target {
            address: self.state().parent.0,
        }
    }

    pub fn poll(&self) -> (ready::Target<'d>, node::Parent<'d>) {
        (self.parent(), self.state().waker())
    }

    fn state(&self) -> &binding::State<'d> {
        self.state.sink()
    }
}

const _: () = {
    assert!(mem::size_of::<Root<'static>>() == mem::size_of::<binding::State<'static>>());
    assert!(mem::align_of::<Root<'static>>() == mem::align_of::<binding::State<'static>>());
};
