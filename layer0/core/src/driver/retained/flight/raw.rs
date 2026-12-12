use std::marker;

use dope_sys::{
    engine::admit::{self, Guard},
    io::{
        reactor::event::{
            Report,
            kind::{self, Native, Send},
        },
        request::Source,
        socket::{accept, addr},
    },
};
use o3::{alloc, depot::arena::slab, mem::slot};

use crate::{
    Backend,
    driver::{
        self,
        life::{
            finish::Finish,
            native::{self, host::Host},
        },
        result,
        retained::flight::{self, GENERATION_BITS, INDEX_BITS, Submission, Target, storage},
        route::{self, indices::SlotIndex, kind::Class},
    },
    io::{
        event::{Member, net::Owned},
        fd::handles,
        socket::{self, msg, option, peer, pending},
        transfer,
    },
};

/// Prepares this driver's arena while retaining its exclusive preparation loan.
pub(in crate::driver) fn prepare<'a, 'd, Tags, const GROUPS: usize, B>(
    local: &'a mut driver::Local<'d>,
    need: flight::Need<Tags, GROUPS, B>,
) -> Result<flight::Prepared<'a, 'd, Tags, GROUPS, B>, alloc::Error> {
    // SAFETY: this consumed Context exclusively lends preparation for 'a.
    // Its arena already lives for 'd; Prepared retains the short loan while
    // topology mutation remains inside the original directory's UnsafeCell.
    let prepared = unsafe {
        local
            .flights
            .0
            .try_batch::<GROUPS, B>(need.into_caps().map(flight::Capacity::get))?
    };
    Ok(flight::Prepared {
        prepared,
        driver: local.driver.brand,
        tags: marker::PhantomData,
    })
}

#[doc(hidden)]
#[repr(transparent)]
pub struct Slots<'d, Tag: route::Tag> {
    slots: storage::raw::Slots<'d, Target, INDEX_BITS, GENERATION_BITS>,
    driver: driver::Invariant<'d>,
    tag: marker::PhantomData<Tag>,
}

pub(crate) struct Front<'slot, 'd, Tag: route::Tag, C: Class> {
    slot: storage::raw::Front<'slot, 'd, Target, INDEX_BITS, GENERATION_BITS>,
    target: Target,
    driver: driver::Invariant<'d>,
    class: marker::PhantomData<(Tag, C)>,
}

impl<'d, Tag: route::Tag, C: Class> From<Front<'_, 'd, Tag, C>> for flight::Reserved<'d, C> {
    fn from(front: Front<'_, 'd, Tag, C>) -> Self {
        Self {
            reservation: front.slot.reserve(front.target),
            driver: front.driver,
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
    /// # Safety
    /// No access to the group's free list may occur before the returned front's loan ends.
    pub(crate) unsafe fn preflight<'a, C: kind::Flight>(
        &self,
        driver: &'a mut driver::Local<'d>,
        target: route::Operation<'d, Tag, C>,
    ) -> Result<(driver::Admission<'a>, Front<'_, 'd, Tag, C>), result::SubmitError> {
        // SAFETY: the native queue admission cannot reenter the flight free list.
        let front = unsafe { self.front(target) }?;
        let native = driver.try_admit()?;
        Ok((native, front))
    }

    pub(crate) fn admit<'a, C: kind::Flight>(
        &self,
        driver: &'a mut driver::Local<'d>,
        target: route::Operation<'d, Tag, C>,
    ) -> Result<(driver::Admission<'a>, flight::Reserved<'d, C>), result::SubmitError> {
        // SAFETY: the returned front is consumed before any other group access.
        let (native, front) = unsafe { self.preflight(driver, target) }?;
        Ok((native, front.into()))
    }

    pub(in crate::driver::retained::flight) fn new(
        slots: storage::raw::Slots<'d, Target, INDEX_BITS, GENERATION_BITS>,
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
        let (native, reserved) = self.admit(driver, target.operation::<kind::Recv>())?;
        Guard::<Host>::recv(native, fd.slot(), flight::Echo::from(&reserved));
        Ok(reserved.into())
    }
}

impl<'d, Tag: route::Tag> Slots<'d, Tag> {
    pub fn recv_dgram(
        &self,
        driver: &mut driver::Local<'d>,
        fd: &handles::Datagram<'d>,
        target: route::Operation<'d, Tag, kind::Recv>,
    ) -> Result<flight::Flight<'d, kind::Recv>, result::SubmitError> {
        let (native, reserved) = self.admit(driver, target)?;
        Guard::<Host>::recv_msg(native, fd, flight::Echo::from(&reserved));
        Ok(reserved.into())
    }
}

impl<'d, Tag: route::Tag> Slots<'d, Tag> {
    pub fn accept(
        &self,
        driver: &mut driver::Local<'d>,
        fd: &handles::Descriptor<'d>,
        target: route::Operation<'d, Tag, kind::Accept>,
    ) -> Result<flight::Flight<'d, kind::Accept>, result::SubmitError> {
        let (native, reserved) = self.admit(driver, target)?;
        Guard::<Host>::accept_multi(native, fd.slot(), flight::Echo::from(&reserved));
        Ok(reserved.into())
    }
}

impl<'d, Tag: route::Tag> Slots<'d, Tag> {
    /// # Safety
    /// Descriptor, target and slots belong to this driver. Keep the descriptor alive and the
    /// bytes fixed and immutable through terminal completion or quiescence.
    pub unsafe fn try_send<'r, const NONEMPTY: bool>(
        &self,
        context: &mut driver::Local<'d>,
        fd: &'r handles::Descriptor<'d>,
        buffer: transfer::View<'r, NONEMPTY>,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Send>, result::SubmitError>
    where
        'd: 'r,
        Tag: route::Select<kind::Send>,
    {
        let (native, reserved) = self.admit(context, target.operation::<kind::Send>())?;
        // SAFETY: the caller retains this descriptor and immutable prefix.
        unsafe {
            admit::raw::Retain::<Host>::send(
                native,
                <Backend as Source<native::Context>>::target(fd.slot()),
                buffer.into_prefix(),
                flight::Echo::from(&reserved),
            );
        }
        Ok(reserved.into())
    }

    /// # Safety
    /// Descriptor, target and slots belong to this driver. Keep the descriptor alive and the
    /// message graph fixed and immutable through terminal completion or quiescence.
    pub unsafe fn try_send_msg<'r>(
        &self,
        context: &mut driver::Local<'d>,
        fd: &'r handles::Descriptor<'d>,
        message: msg::Message<'r>,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Send>, result::SubmitError>
    where
        'd: 'r,
        Tag: route::Select<kind::Send>,
    {
        let (native, reserved) = self.admit(context, target.operation::<kind::Send>())?;
        // SAFETY: the caller retains this descriptor and immutable message graph.
        unsafe {
            admit::raw::Retain::<Host>::send_msg(
                native,
                <Backend as Source<native::Context>>::target(fd.slot()),
                message,
                flight::Echo::from(&reserved),
            );
        }
        Ok(reserved.into())
    }

    /// # Safety
    /// Listener, target and slots belong to this driver. Keep the listener alive and the
    /// exclusive peer output fixed through terminal completion or quiescence.
    pub(in crate::driver::retained) unsafe fn try_accept(
        &self,
        context: &mut driver::Local<'d>,
        fd: &handles::Descriptor<'d>,
        peer: &mut addr::Storage,
        target: route::Operation<'d, Tag, kind::Accept>,
    ) -> Result<flight::Flight<'d, kind::Accept>, result::SubmitError> {
        let (native, reserved) = self.admit(context, target)?;
        // SAFETY: the caller retains this listener and exclusive peer output.
        unsafe {
            admit::raw::Retain::<Host>::accept(
                native,
                <Backend as Source<native::Context>>::target(fd.slot()),
                peer,
                flight::Echo::from(&reserved),
            );
        }
        Ok(reserved.into())
    }

    /// # Safety
    /// Retain this driver's listener through terminal completion or quiescence.
    pub unsafe fn accept_fd<const MULTI: bool>(
        &self,
        driver: &mut driver::Local<'d>,
        listener: &handles::Descriptor<'d>,
        target: route::Operation<'d, Tag, kind::AcceptFd>,
    ) -> Result<flight::Flight<'d, kind::AcceptFd>, result::OwnedAccept> {
        let slot = <Backend as Source<native::Context>>::target(listener.slot());
        let request = <Backend as accept::Owned<native::Context>>::accept_fd::<MULTI>(&slot)
            .ok_or(result::OwnedAccept::Unsupported)?;
        // SAFETY: the caller retains the listening slot through the owned-fd completion.
        unsafe { self.try_submit(driver, Submission::bind(request, target)) }
            .map_err(result::OwnedAccept::Submit)
    }

    /// # Safety
    /// Target and slots belong to this driver. Retain every request borrow through completion or quiescence.
    pub unsafe fn try_submit<'r, C: kind::Flight>(
        &self,
        context: &mut driver::Local<'d>,
        entry: Submission<'r, 'd, Tag, C>,
    ) -> Result<flight::Flight<'d, C>, result::SubmitError>
    where
        'd: 'r,
    {
        let Submission { raw, target } = entry;
        let (native, reserved) = self.admit(context, target)?;
        // SAFETY: the caller retains every request borrow through completion.
        unsafe { admit::raw::Retain::<Host>::submit(native, raw, flight::Echo::from(&reserved)) };
        Ok(reserved.into())
    }
}

impl<'d, Tag: route::Tag> Slots<'d, Tag> {
    pub fn tune(
        &self,
        driver: &mut driver::Local<'d>,
        target: route::Target<'d, Tag>,
        fd: handles::Descriptor<'d>,
        options: Option<&option::Plan>,
    ) -> Result<option::Tuning<'d>, pending::Rejection<'d>>
    where
        Tag: route::Select<kind::Tuning>,
    {
        let slot = fd.slot();
        // SAFETY: the submitted descriptor and its branded flight stay owned through completion.
        // The native queue cannot reenter the free list or relocate its pinned option values.
        unsafe {
            admit::raw::Socket::<Host, _, { option::MAX_STREAM_OPTIONS }>::tune(
                &mut *driver.backend,
                (self, target.operation::<kind::Tuning>()),
                (fd, driver.driver.brand),
                slot,
                options.map(option::Plan::cursor),
                &mut driver.retry,
            )
        }
    }

    pub fn peer(
        &self,
        driver: &mut driver::Local<'d>,
        target: route::Target<'d, Tag>,
        fd: handles::Descriptor<'d>,
    ) -> Result<peer::Query<'d>, pending::Rejection<'d>>
    where
        Tag: route::Select<kind::Tuning>,
    {
        let slot = fd.slot();
        unsafe {
            admit::raw::Socket::<Host, _, { option::MAX_STREAM_OPTIONS }>::peer(
                &mut *driver.backend,
                (self, target.operation::<kind::Tuning>()),
                (fd, driver.driver.brand),
                slot,
                &mut driver.retry,
            )
        }
    }

    /// # Safety
    /// The descriptor, target and slots belong to this driver's scope. Retain the
    /// exact address and descriptor through terminal completion or quiescence.
    pub unsafe fn try_connect<A>(
        &self,
        context: &mut driver::Local<'d>,
        target: route::Target<'d, Tag>,
        fd: &handles::Descriptor<'d>,
        options: &option::Set,
        address: &A,
    ) -> Result<flight::Flight<'d, kind::Connect>, pending::Cause>
    where
        Tag: route::Select<kind::Connect>,
        A: socket::Prepared,
    {
        // SAFETY: the caller retains the original descriptor and address for this
        // driver's typed flight. Native submission borrows both without relocation.
        unsafe {
            admit::raw::Socket::<Host, _, { option::MAX_STREAM_OPTIONS }>::connect(
                &mut *context.backend,
                (self, target.operation::<kind::Connect>()),
                fd.slot(),
                options.non_empty(),
                address.view().native(),
                &mut context.retry,
            )
        }
    }
}

/// Owns initialized operation backing in the same physical native flight cells.
pub struct Backing<'d, Tag: route::Tag, B> {
    slots: storage::raw::Slots<'d, Target, INDEX_BITS, GENERATION_BITS>,
    driver: driver::Invariant<'d>,
    owner: marker::PhantomData<(Tag, B)>,
}

impl<'d, Tag: route::Tag, B> Backing<'d, Tag, B> {
    pub(super) fn new(
        slots: storage::raw::Slots<'d, Target, INDEX_BITS, GENERATION_BITS>,
        driver: driver::Invariant<'d>,
    ) -> Self {
        Self {
            slots,
            driver,
            owner: marker::PhantomData,
        }
    }

    pub fn front(&mut self) -> Result<Vacant<'_, 'd, Tag, B>, slab::Vacancy> {
        Ok(Vacant {
            // SAFETY: this exclusive typed owner loan excludes group access.
            slot: unsafe { self.slots.front()? },
            owner: marker::PhantomData,
        })
    }

    pub fn complete<'slot, 'event, S: route::Selection>(
        &'slot mut self,
        done: Member<'event, 'd, Owned<'d>, S>,
    ) -> Result<
        Option<slot::Occupied<'slot, storage::raw::Retiring<B, true>>>,
        Member<'event, 'd, Owned<'d>, S>,
    > {
        match done.get().completion.sink().attachment(&self.slots) {
            Some(true) => {}
            Some(false) => return Ok(None),
            None => return Err(done),
        }
        let (complete, ()) = done.take().0.completion.into_parts();
        // SAFETY: same-group admission proves B's allocation layout; ATTACHED
        // retains initialization after any intervening quiescent Finish.
        Ok(Some(unsafe {
            storage::raw::Retiring::occupy(complete.into_pointer())
        }))
    }

    pub fn finish<'slot>(
        &'slot mut self,
        proof: &Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) -> storage::raw::Drain<'slot, B> {
        self.driver = proof.brand();
        // SAFETY: the matching driver is quiescent. The mutable group loan
        // transfers only each backing's authority, preserving held completion loans.
        unsafe { storage::raw::Drain::new(&mut self.slots) }
    }
}

impl<Tag: route::Tag, B> Drop for Backing<'_, Tag, B> {
    fn drop(&mut self) {
        // SAFETY: unsafe native submission requires retaining this entire graph
        // through terminal completion or quiescence. No loan survives this owner.
        for entry in unsafe { storage::raw::Drain::<B>::new(&mut self.slots) } {
            drop(entry);
        }
    }
}

pub struct Vacant<'slot, 'd, Tag: route::Tag, B> {
    pub(super) slot: storage::raw::Front<'slot, 'd, Target, INDEX_BITS, GENERATION_BITS>,
    pub(super) owner: marker::PhantomData<(&'slot mut B, Tag)>,
}

impl<'slot, 'd, Tag: route::Tag, B> Vacant<'slot, 'd, Tag, B> {
    pub fn slot(&self) -> SlotIndex {
        // SAFETY: the admitted native index is bounded by the same SLOT_BITS.
        unsafe { SlotIndex::encode(self.slot.index()) }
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
        target: route::Operation<'d, Tag, Send>,
    ) -> slot::Occupied<'slot, storage::raw::Retiring<B, true>> {
        let mut target = Target::new(target);
        target.kind = Native::SendOwned;
        let pointer = self.slot.occupy(target);
        // SAFETY: the caller initialized this exact backing before publication.
        unsafe { storage::raw::Retiring::occupy(pointer) }
    }
}
