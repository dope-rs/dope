use std::mem;

use dope_core::driver::route::{Identity, KeyTag, indices::SlotIndex};

use crate::service::pool::{self, dials};

/// Dropping admission leaves the submitted dial owned by its transport finalizer.
pub(in crate::service::pool) struct Connect<'a, 'd, ID: Identity> {
    pub(super) dial: &'a dials::Dial<'d, ID>,
    pub(super) target: pool::Target,
}

impl<ID: Identity> Connect<'_, '_, ID> {
    pub(in crate::service::pool) const fn target(&self) -> pool::Target {
        self.target
    }

    pub(in crate::service::pool) fn commit(self, target: pool::Target) {
        self.dial.state.set(dials::State::Connected(target));
    }
}

const _: [(); mem::size_of::<Connect<'static, 'static, KeyTag<0>>>()] =
    [(); mem::size_of::<(&dials::Dial<'static, KeyTag<0>>, pool::Target)>()];
const _: [(); 1] = [(); (mem::size_of::<Connect<'static, 'static, KeyTag<0>>>()
    <= mem::size_of::<(&mut (), SlotIndex, pool::Target)>()) as usize];
