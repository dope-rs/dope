use std::mem;

use dope_core::driver::{
    self, result,
    retained::flight,
    route::{Identity, KeyTag},
};
use o3::{
    base::num::Epoch,
    depot::arena::{linked, slab::sibling},
    mem::slot,
};

use crate::network::{
    MAX, Path,
    conn::{event, pool, pool::recv::storage::sealed, setup::Native},
    wire,
};

pub(crate) mod controls;
pub mod delivery;
pub mod input;
pub mod reserve;
pub mod storage;

type Vacancy<'a, 'd, R> =
    linked::raw::Vacant<event::Completion<'d, R>, linked::raw::Bound<'a, event::Completion<'d, R>>>;

pub struct Borrow<'a, 'd: 'a, ID: Identity, P: storage::Mode, R: 'a = ()> {
    pub(crate) rearm: Rearm<'a, 'd, ID>,
    pub(crate) storage: P::Bound<'a, 'd, R>,
}

impl<'d, ID: Identity, P: storage::Mode, R> Borrow<'_, 'd, ID, P, R> {
    pub(crate) fn reject(
        &mut self,
        bytes: slot::Occupied<'_, crate::Received<'d>>,
        receipt: R,
        arm: bool,
        cause: event::ControlRecv,
    ) -> event::Disposition {
        drop(bytes);
        drop(receipt);
        self.rearm.queue_if(arm);
        event::Disposition::Control(cause)
    }
}

/// A receive identity and its admitted slot in the original rearm allocation.
pub struct Rearm<'a, 'd, ID: Identity> {
    queue: sibling::Admitted<'a, 'd, Path<ID>, MAX, pool::Rearms>,
    keys: pool::Keyspace<'d, ID>,
    epoch: Epoch,
}

impl<'d, ID: Identity> Rearm<'_, 'd, ID> {
    pub(crate) fn key(&self) -> pool::Key<'d, ID> {
        self.keys.bind(self.queue.key(), self.epoch)
    }

    pub(crate) fn queue(&mut self) {
        self.queue.entry().schedule::<true>(());
    }

    pub(crate) fn queue_if(&mut self, arm: bool) {
        if arm {
            self.queue();
        }
    }

    pub(crate) fn remove(&mut self) {
        self.queue.entry().unlink(());
    }

    pub(crate) fn submit<'w, W: wire::Spec + 'w, S>(
        &mut self,
        slot: &mut crate::Row<'w, 'd, ID, W, S, impl Native<'d>>,
        flights: &flight::raw::Slots<'d, ID>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), result::SubmitError>
    where
        'd: 'w,
        ID: 'w,
    {
        let submit =
            match sealed::arm::<_, _, false>(&mut slot.0, self.key().target(), flights, driver) {
                Ok(submit) => submit,
                Err(cause) => {
                    self.remove();
                    return Err(cause);
                }
            };
        if submit.is_needed() {
            self.queue();
        }
        Ok(())
    }
}

const _: () = {
    assert!(mem::size_of::<Rearm<'static, 'static, KeyTag<0>>>() == 24);
    assert!(mem::size_of::<Option<Rearm<'static, 'static, KeyTag<0>>>>() == 24);
};
