use std::marker;

use dope_sys::io::reactor::event::Report;
use o3::{depot::arena::slab, mem::slot};

use crate::{
    driver::{
        self,
        life::finish::Finish,
        retained::flight::{
            self, GENERATION_BITS, INDEX_BITS, Target,
            storage::state::{self, Drain, Retiring},
        },
        route,
    },
    io::event::{Member, net::Owned},
};

/// Owns initialized operation backing in the same physical native flight cells.
pub struct Backing<'d, Tag: route::Tag, B> {
    slots: state::Slots<'d, Target, INDEX_BITS, GENERATION_BITS>,
    driver: driver::Invariant<'d>,
    owner: marker::PhantomData<(Tag, B)>,
}

impl<'d, Tag: route::Tag, B> Backing<'d, Tag, B> {
    pub(super) fn new(
        slots: state::Slots<'d, Target, INDEX_BITS, GENERATION_BITS>,
        driver: driver::Invariant<'d>,
    ) -> Self {
        Self {
            slots,
            driver,
            owner: marker::PhantomData,
        }
    }

    pub fn front(&mut self) -> Result<flight::raw::Vacant<'_, 'd, Tag, B>, slab::Vacancy> {
        Ok(flight::raw::Vacant {
            // SAFETY: this exclusive typed owner loan excludes group access.
            slot: unsafe { self.slots.front()? },
            owner: marker::PhantomData,
        })
    }

    pub fn complete<'slot, 'event, S: route::Selection>(
        &'slot mut self,
        done: Member<'event, 'd, Owned<'d>, S>,
    ) -> Result<Option<slot::Occupied<'slot, Retiring<B, true>>>, Member<'event, 'd, Owned<'d>, S>>
    {
        if !done.get().completion.is_group(self.slots.as_ptr()) {
            return Err(done);
        }
        if !done.get().completion.is_attached() {
            return Ok(None);
        }
        let complete = Owned::consume(done.into_slot());
        // SAFETY: same-group admission proves B's allocation layout; ATTACHED
        // retains initialization after any intervening quiescent Finish.
        Ok(Some(unsafe { Retiring::occupy(complete.into_pointer()) }))
    }

    pub fn finish<'slot>(
        &'slot mut self,
        proof: &Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) -> Drain<'slot, B> {
        self.driver = proof.brand();
        // SAFETY: the matching driver is quiescent. The mutable group loan
        // transfers only each backing's authority, preserving held completion loans.
        unsafe { Drain::new(&mut self.slots) }
    }
}

impl<Tag: route::Tag, B> Drop for Backing<'_, Tag, B> {
    fn drop(&mut self) {
        // SAFETY: unsafe native submission requires retaining this entire graph
        // through terminal completion or quiescence. No loan survives this owner.
        for entry in unsafe { Drain::<B>::new(&mut self.slots) } {
            drop(entry);
        }
    }
}
