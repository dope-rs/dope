use std::marker;

use dope_sys::engine::admit::Guard;
use o3::{depot::arena::slab, mem::slot};

use crate::{
    Backend, driver,
    driver::{
        life::native::host::Host,
        result,
        retained::{
            flight,
            flight::{GENERATION_BITS, INDEX_BITS, Target, storage},
        },
        route,
        route::kind,
    },
    io::fd::handles,
};

#[doc(hidden)]
#[repr(transparent)]
pub struct Slots<'d, Tag: route::Tag> {
    slots: storage::Slots<'d, Target, INDEX_BITS, GENERATION_BITS>,
    driver: driver::Invariant<'d>,
    tag: marker::PhantomData<Tag>,
}

pub(crate) struct Front<'slot, 'd, Tag: route::Tag, C: kind::Class> {
    slot: storage::Front<'slot, 'd, Target, INDEX_BITS, GENERATION_BITS>,
    target: Target,
    driver: driver::Invariant<'d>,
    class: marker::PhantomData<(Tag, C)>,
}

impl<'d, Tag: route::Tag, C: kind::Class> Front<'_, 'd, Tag, C> {
    pub(crate) fn reserve(self) -> flight::Reserved<'d, C> {
        flight::Reserved {
            reservation: self.slot.reserve(self.target),
            driver: self.driver,
            class: marker::PhantomData,
        }
    }
}

impl<'d, Tag: route::Tag> Slots<'d, Tag> {
    /// # Safety
    /// No access to this group's free list may occur before this loan ends.
    pub(crate) unsafe fn front<C: kind::Flight>(
        &self,
        target: route::Operation<'d, Tag, C>,
    ) -> Result<Front<'_, 'd, Tag, C>, slab::Vacancy> {
        Ok(Front {
            // SAFETY: the caller retains exclusive admission until reserve.
            slot: unsafe { self.slots.front()? },
            target: Target::new(target),
            driver: self.driver,
            class: marker::PhantomData,
        })
    }
    pub(super) fn new(
        slots: storage::Slots<'d, Target, INDEX_BITS, GENERATION_BITS>,
        driver: driver::Invariant<'d>,
    ) -> Self {
        Self {
            slots,
            driver,
            tag: marker::PhantomData,
        }
    }
}
impl<'d, Tag: route::Tag + route::Select<kind::Recv>> Slots<'d, Tag> {
    pub fn recv(
        &self,
        driver: &mut driver::Local<'d>,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Recv>, result::SubmitError> {
        // SAFETY: native admission cannot access this group's free list.
        let front = unsafe { self.front(target.operation::<kind::Recv>()) }?;
        let native = driver.native().try_admit()?;
        let reserved = front.reserve();
        Guard::<Host<Backend>>::recv(native, fd.slot(), reserved.key());
        Ok(reserved.commit())
    }
}

impl<'d, Tag: route::Tag + route::Select<kind::Send>> Slots<'d, Tag> {
    pub fn shutdown(
        &self,
        driver: &mut driver::Local<'d>,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Send>, result::SubmitError> {
        // SAFETY: native admission cannot access this group's free list.
        let front = unsafe { self.front(target.operation::<kind::Send>()) }?;
        let native = driver.native().try_admit()?;
        let reserved = front.reserve();
        Guard::<Host<Backend>>::shutdown(native, fd.slot(), reserved.key());
        Ok(reserved.commit())
    }
}

impl<'d, Tag: route::Tag> Slots<'d, Tag> {
    pub fn recv_dgram(
        &self,
        driver: &mut driver::Local<'d>,
        fd: &handles::Datagram<'d>,
        target: route::Operation<'d, Tag, kind::Recv>,
    ) -> Result<flight::Flight<'d, kind::Recv>, result::SubmitError> {
        // SAFETY: native admission cannot access this group's free list.
        let front = unsafe { self.front(target) }?;
        let native = driver.native().try_admit()?;
        let reserved = front.reserve();
        Guard::<Host<Backend>>::recv_msg(native, fd, reserved.key());
        Ok(reserved.commit())
    }
}

impl<'d, Tag: route::Tag> Slots<'d, Tag> {
    pub fn accept(
        &self,
        driver: &mut driver::Local<'d>,
        fd: &handles::Descriptor<'d>,
        target: route::Operation<'d, Tag, kind::Accept>,
    ) -> Result<flight::Flight<'d, kind::Accept>, result::SubmitError> {
        // SAFETY: native admission cannot access this group's free list.
        let front = unsafe { self.front(target) }?;
        let native = driver.native().try_admit()?;
        let reserved = front.reserve();
        Guard::<Host<Backend>>::accept_multi(native, fd.slot(), reserved.key());
        Ok(reserved.commit())
    }
}

/// Owns initialized operation backing in the same physical native flight cells.
pub struct Retained<'d, Tag: route::Tag, B> {
    slots: storage::Slots<'d, Target, INDEX_BITS, GENERATION_BITS>,
    driver: driver::Invariant<'d>,
    owner: marker::PhantomData<(Tag, B)>,
}

pub struct RetainedFront<'slot, 'd, Tag: route::Tag, B> {
    slot: storage::Front<'slot, 'd, Target, INDEX_BITS, GENERATION_BITS>,
    owner: marker::PhantomData<(&'slot mut B, Tag)>,
}

impl<'d, Tag: route::Tag, B> Retained<'d, Tag, B> {
    pub(super) fn new(
        slots: storage::Slots<'d, Target, INDEX_BITS, GENERATION_BITS>,
        driver: driver::Invariant<'d>,
    ) -> Self {
        Self {
            slots,
            driver,
            owner: marker::PhantomData,
        }
    }

    pub fn front(&mut self) -> Result<RetainedFront<'_, 'd, Tag, B>, slab::Vacancy> {
        Ok(RetainedFront {
            // SAFETY: this exclusive typed owner loan excludes group access.
            slot: unsafe { self.slots.front()? },
            owner: marker::PhantomData,
        })
    }

    pub fn complete<'slot, 'event, S: route::Selection>(
        &'slot mut self,
        done: crate::io::event::Member<'event, 'd, crate::io::event::net::send::Owned<'d>, S>,
    ) -> Result<
        Option<slot::Occupied<'slot, flight::Retiring<B, true>>>,
        crate::io::event::Member<'event, 'd, crate::io::event::net::send::Owned<'d>, S>,
    > {
        if !done
            .get()
            .completion
            .header_matches(self.slots.header_pointer())
        {
            return Err(done);
        }
        if !done.get().completion.is_attached() {
            return Ok(None);
        }
        let complete = crate::io::event::net::send::Owned::consume(done.into_occupied());
        // SAFETY: same-group admission proves B's allocation layout; ATTACHED
        // retains initialization after any intervening quiescent Finish.
        Ok(Some(unsafe {
            flight::Retiring::occupy(complete.into_pointer())
        }))
    }

    pub fn finish<'slot>(
        &'slot mut self,
        proof: &crate::driver::life::finish::Finish<'_, 'd, impl crate::io::Report>,
    ) -> flight::RetainedDrain<'slot, B> {
        self.driver = proof.brand();
        // SAFETY: the matching driver is quiescent. The mutable group loan
        // transfers only each backing's authority, preserving held completion loans.
        unsafe { flight::RetainedDrain::new(&mut self.slots) }
    }
}

impl<'slot, 'd, Tag: route::Tag, B> RetainedFront<'slot, 'd, Tag, B> {
    pub fn slot(&self) -> route::indices::SlotIndex {
        // SAFETY: the admitted native index is bounded by the same SLOT_BITS.
        unsafe { route::indices::SlotIndex::encode(self.slot.index()) }
    }

    pub fn as_mut_ptr(&mut self) -> *mut B {
        // SAFETY: the matching Prepared admitted this Cell<B> layout, and the
        // mutable Retained loan excludes every other claim of this free cell.
        unsafe { self.slot.backing::<B>() }
    }

    /// # Safety
    /// This front's backing must be fully initialized; no raw access may remain.
    pub unsafe fn occupy(
        self,
        target: route::Operation<'d, Tag, kind::Send>,
    ) -> slot::Occupied<'slot, flight::Retiring<B, true>> {
        let mut target = Target::new(target);
        target.kind = kind::Native::SendOwned;
        let pointer = self.slot.occupy(target);
        // SAFETY: the caller initialized this exact backing before publication.
        unsafe { flight::Retiring::occupy(pointer) }
    }
}

impl<Tag: route::Tag, B> Drop for Retained<'_, Tag, B> {
    fn drop(&mut self) {
        // SAFETY: unsafe native submission requires retaining this entire graph
        // through terminal completion or quiescence. No loan survives this owner.
        for entry in unsafe { flight::RetainedDrain::<B>::new(&mut self.slots) } {
            drop(entry);
        }
    }
}
