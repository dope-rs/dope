use std::mem;

use dope_core::driver::{
    self, result, retained::flight,
    route::{Identity, KeyTag, indices::SlotIndex},
};
use o3::{
    depot,
    depot::{
        queue::indexed::{exact, fifo},
    },
};

use crate::{
    network::{connection::{pool, slot::types}, wire},
};

pub mod arrival;
pub mod delivery;
pub mod input;
pub(crate) mod receiver;
pub mod reserve;
pub mod storage;

type Queue = fifo::List<(), SlotIndex>;

pub(crate) struct State<'d, P: storage::raw::Mode, R = ()> {
    pub(crate) rearm: Queue,
    pub(crate) storage: P::Storage<'d, R>,
}

pub(crate) struct Borrow<'a, 'd: 'a, ID: Identity, P: storage::raw::Mode, R: 'a = ()>
{
    pub(crate) rearm: Rearm<'a, 'd, ID>,
    pub(crate) storage: P::Bound<'a, 'd, R>,
}

mod rearm {
    use super::{Identity, Queue, pool};

    /// A receive identity and its admitted slot in the original rearm allocation.
    pub struct Rearm<'a, 'd, ID: Identity> {
        pub(super) queue: &'a mut Queue,
        pub(super) key: pool::Key<'d, ID>,
    }
}
pub(crate) use rearm::Rearm;

impl<'d, ID: Identity> Rearm<'_, 'd, ID> {
    pub(crate) fn reborrow(&mut self) -> Rearm<'_, 'd, ID> {
        Rearm { queue: &mut *self.queue, key: self.key }
    }

    pub(crate) fn key(&self) -> pool::Key<'d, ID> {
        self.key
    }

    fn entry(&mut self) -> exact::Entry<'_, (), SlotIndex> {
        // SAFETY: this key selects a resident in the table paired with this queue.
        unsafe { depot::raw::Proof::new((&mut *self.queue, self.key.lane())) }.into()
    }

    pub(crate) fn queue(&mut self) {
        self.entry().schedule(());
    }

    pub(crate) fn remove(&mut self) {
        self.entry().unlink(());
    }

    pub(crate) fn submit<'w, W: wire::Spec + 'w, S>(
        &mut self,
        slot: &mut types::Connection<'w, 'd, ID, W, S>,
        flights: &flight::Slots<'d, ID>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<(), result::SubmitError>
    where
        'd: 'w,
        ID: 'w,
    {
        let submit = match slot.submit_recv::<false>(self.key.target(), flights, driver) {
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

// SAFETY: the input Live retains the original State and a resident of its paired table.
unsafe impl<'a, 'd: 'a, ID: Identity, P: storage::raw::Mode, R: 'a>
    depot::raw::Project<pool::Key<'d, ID>> for &'a mut State<'d, P, R>
{
    type Output = Borrow<'a, 'd, ID, P, R>;

    unsafe fn project(self, key: pool::Key<'d, ID>) -> Self::Output {
        use o3::depot::raw::Proof;
        // SAFETY: construction uses the same admitted capacity for both tables.
        let slot = unsafe { Proof::new((&mut self.storage, key.index().into_usize())) };
        let storage = P::bind::<R>(slot);
        Borrow {
            rearm: Rearm {
                queue: &mut self.rearm,
                key,
            },
            storage,
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Rearm<'static, 'static, KeyTag<0>>>() == 24);
    assert!(mem::size_of::<Option<Rearm<'static, 'static, KeyTag<0>>>>() == 24);
};
