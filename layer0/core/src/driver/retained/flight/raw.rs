use std::marker;

use dope_sys::{
    engine::admit::{self, Guard},
    io::{
        reactor::event::kind::{self, Native, Send},
        request::Source,
        socket::{accept, addr},
    },
};
use o3::{
    alloc,
    base::{cell::region, num::Epoch},
    depot::arena::slab,
    mem::slot,
};

use crate::{
    Backend, Vacancy,
    driver::{
        self,
        life::native::Context,
        result,
        retained::{
            Authority, Granted, Permit,
            flight::{self, Target, Terminal},
        },
        route::{
            self,
            indices::SlotIndex,
            kind::{Any, Class},
        },
    },
    io::{
        event::{Member, net::Owned},
        fd::handles,
        fs,
        socket::{self, option, peer, pending},
    },
    ring::sealed::host,
};

/// Prepares this driver's arena while retaining its exclusive preparation loan.
pub(in crate::driver) fn prepare<'a, 'd, Tags, const GROUPS: usize, B: 'd>(
    local: &'a mut driver::Local<'d>,
    need: flight::Need<Tags, GROUPS, B>,
) -> Result<flight::Prepared<'a, 'd, Tags, GROUPS, B>, alloc::Error> {
    let prepared = local
        .flights
        .builder
        .try_batch::<GROUPS, B>(need.into_caps().map(flight::Capacity::get))?;
    Ok(flight::Prepared {
        prepared,
        driver: local.driver.brand,
        tags: marker::PhantomData,
    })
}

#[doc(hidden)]
#[repr(transparent)]
pub struct Slots<'d, Tag: route::Tag, B = ()> {
    pub(super) slots: flight::Slots<'d, B>,
    driver: driver::Invariant<'d>,
    tag: marker::PhantomData<Tag>,
}

#[must_use = "a reserved flight must be committed or released"]
pub(crate) struct Reserved<'q, 'd, C: Class = Any> {
    pub(super) reservation: flight::Reserved<'q, 'd>,
    authority: Authority,
    pub(super) driver: driver::Invariant<'d>,
    class: marker::PhantomData<C>,
}

type Issued<'a, A> = admit::Issued<Vacancy<'a>, crate::Token, A>;

impl<C: kind::Flight> From<&Reserved<'_, '_, C>> for crate::Token {
    fn from(reserved: &Reserved<'_, '_, C>) -> Self {
        Self::issued(flight::Echo::from(reserved), C::FLIGHT)
    }
}

impl<C: kind::Flight> Reserved<'_, '_, C> {
    pub(crate) fn retain<'a, A>(&self, grant: fs::Grant<'a, A>) -> (Issued<'a, A>, Authority) {
        let (native, args) = grant.into_parts();
        let issued = Granted(native, self.into(), args).issue(&self.authority);
        (issued, self.authority)
    }

    pub(crate) fn issue<'a, A>(
        &self,
        native: Vacancy<'a>,
        grant: socket::raw::Grant<A>,
    ) -> Issued<'a, A> {
        Granted(native, self.into(), grant.into_inner()).issue(&self.authority)
    }
}

impl<'d, Tag: route::Tag, B: Copy + 'd> Slots<'d, Tag, B> {
    fn occupy<'q, C: kind::Flight>(
        &self,
        front: flight::Vacant<'_, 'd, B>,
        target: route::Operation<'d, Tag, C>,
        flights: &'q flight::Installed<'d>,
    ) -> Reserved<'q, 'd, C> {
        Reserved {
            reservation: front.reserve(Target::new(target), &flights.port),
            authority: flights.authority,
            driver: self.driver,
            class: marker::PhantomData,
        }
    }

    pub(crate) fn try_reserve<'q, C: kind::Flight>(
        &self,
        target: route::Operation<'d, Tag, C>,
        flights: &'q flight::Installed<'d>,
    ) -> Result<Reserved<'q, 'd, C>, result::SubmitError> {
        Ok(self.occupy(self.slots.try_vacancy()?, target, flights))
    }

    pub(crate) fn admit<'a, C: kind::Flight>(
        &self,
        driver: impl Into<driver::Sender<'a, 'd>>,
        target: route::Operation<'d, Tag, C>,
    ) -> Result<(Vacancy<'a>, Reserved<'a, 'd, C>), result::SubmitError>
    where
        'd: 'a,
    {
        let driver = driver.into();
        let front = self.slots.try_vacancy()?;
        let (native, flights) = driver.try_admit()?;
        Ok((native, self.occupy(front, target, flights)))
    }
}

impl<'d, Tag: route::Tag, B> Slots<'d, Tag, B> {
    pub(in crate::driver::retained::flight) fn new(
        slots: flight::Slots<'d, B>,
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
        Guard::<Context>::recv(native, fd.slot(), (&reserved).into());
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
        Guard::<Context>::recv_msg(native, fd, (&reserved).into());
        Ok(reserved.into())
    }
}

impl<'d, Tag: route::Tag, B: Copy + 'd> Slots<'d, Tag, B> {
    pub fn accept(
        &self,
        driver: &mut driver::Local<'d>,
        fd: &handles::Descriptor<'d>,
        target: route::Operation<'d, Tag, kind::Accept>,
    ) -> Result<flight::Flight<'d, kind::Accept>, result::SubmitError> {
        let (native, reserved) = self.admit(driver, target)?;
        Guard::<Context>::accept_multi(native, fd.slot(), (&reserved).into());
        Ok(reserved.into())
    }
}

impl<'d, Tag: route::Tag + route::Select<kind::Send>> Slots<'d, Tag> {
    pub fn shutdown(
        &self,
        driver: &mut driver::Local<'d>,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Send>, result::SubmitError> {
        let (native, reserved) = self.admit(driver, target.operation::<kind::Send>())?;
        Guard::<Context>::shutdown(native, fd.slot(), (&reserved).into());
        Ok(reserved.into())
    }
}

impl<'d, Tag: route::Tag> Slots<'d, Tag> {
    pub fn accept_fd<const MULTI: bool>(
        &self,
        driver: &mut driver::Local<'d>,
        listener: &handles::Descriptor<'d>,
        target: route::Operation<'d, Tag, kind::AcceptFd>,
    ) -> Result<flight::Flight<'d, kind::AcceptFd>, result::OwnedAccept> {
        let permit = <Backend as accept::Batch>::batch().ok_or(result::OwnedAccept::Unsupported)?;
        let (native, reserved) = self
            .admit(driver, target)
            .map_err(result::OwnedAccept::Submit)?;
        Guard::<Context>::accept_fd::<MULTI>(native, permit, listener.slot(), (&reserved).into());
        Ok(reserved.into())
    }
}

impl<'d, Tag: route::Tag<Class = kind::Accept>> Slots<'d, Tag, addr::Storage> {
    pub(in crate::driver::retained) fn try_accept(
        &self,
        context: &mut driver::Local<'d>,
        fd: &handles::Descriptor<'d>,
        target: route::Operation<'d, Tag, kind::Accept>,
    ) -> Result<flight::Flight<'d, kind::Accept, addr::Storage>, result::SubmitError> {
        let front = self.slots.try_vacancy()?;
        let (native, flights) = driver::Sender::from(context).try_admit()?;
        let target = Target::new(target);
        let mut staged = front.fill(target, addr::Storage::empty(), &flights.port);
        let key = crate::Token::issued(flight::Echo::from_inner(staged.wire()), target.kind);
        let slot = <Backend as Source<Context>>::target(fd.slot());
        let grant = Granted(native, key, (slot, staged.backing()));
        admit::Retain::<Context>::accept(grant.issue(&flights.authority));
        Ok(flight::Flight {
            flight: staged.ticket(),
            driver: self.driver,
            class: marker::PhantomData,
        })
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
        host::tune(
            driver,
            (self, target.operation::<kind::Tuning>()),
            fd,
            options,
        )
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
        host::peer(driver, (self, target.operation::<kind::Tuning>()), fd)
    }

    /// # Safety
    /// The descriptor, target and slots belong to this driver's scope. Retain the
    /// exact address and descriptor through terminal completion or quiescence.
    pub unsafe fn try_connect<A>(
        &self,
        context: &mut driver::Local<'d>,
        target: route::Target<'d, Tag>,
        fd: handles::Descriptor<'d>,
        options: &option::Set,
        address: &A,
    ) -> Result<pending::Owner<'d, kind::Connect>, pending::Rejection<'d>>
    where
        Tag: route::Select<kind::Connect>,
        A: socket::Prepared,
    {
        let grant = Granted(
            (self, target.operation::<kind::Connect>()),
            fd.slot(),
            address.view().native(),
        );
        match host::connect(context, grant, options.non_empty()) {
            Ok(flight) => Ok(pending::Owner::new(fd, flight)),
            Err(cause) => Err(((fd, self.driver), cause).into()),
        }
    }
}

pub struct Backing<'d, Tag: route::Tag, B: 'd> {
    slots: flight::Cells<'d, B>,
    tag: marker::PhantomData<Tag>,
}

type Pair<'s, 'd, Tag, B, J> = (Place<'s, 'd, Tag, B, J>, slot::Vacant<'s, B, J>);

impl<'d, Tag: route::Tag, B: 'd> Backing<'d, Tag, B> {
    pub(super) fn new(slots: flight::Cells<'d, B>) -> Self {
        Self {
            slots,
            tag: marker::PhantomData,
        }
    }

    pub fn place<'s, 'j, Q, N>(
        &'s mut self,
        seed: region::Seed<'j, Q, N>,
    ) -> Result<Pair<'s, 'd, Tag, B, region::Identity<'j, 0, Q>>, slab::Vacancy> {
        let (place, slot) = self.slots.place(seed)?;
        Ok((Place(place, marker::PhantomData), slot))
    }

    pub(crate) fn take(
        &mut self,
        done: Terminal<'d>,
    ) -> Result<Option<slot::Occupied<'_, B>>, Terminal<'d>> {
        match self.slots.take(done.inner) {
            Ok(value) => Ok(value),
            Err(inner) => Err(Terminal {
                inner,
                driver: done.driver,
            }),
        }
    }

    pub fn complete<'slot, 'event, S: route::Selection>(
        &'slot mut self,
        done: Member<'event, 'd, Owned<'d>, S>,
    ) -> Result<Option<slot::Occupied<'slot, B>>, Member<'event, 'd, Owned<'d>, S>> {
        let (done, slot, route) = done.split();
        match self.take(done.completion) {
            Ok(value) => Ok(value),
            Err(other) => Err(Member::restore(Owned::new(other, done.result), slot, route)),
        }
    }

    pub fn finish<'s>(&'s mut self, proof: &'s flight::Stopped<'_, 'd>) -> Drain<'s, 'd, B> {
        Drain(self.slots.retire(&proof.0))
    }
}

pub struct Drain<'s, 'd, B: 'd>(flight::Retire<'s, 'd, B>);

impl<'s, 'd, B: 'd> Iterator for Drain<'s, 'd, B> {
    type Item = (SlotIndex, Epoch, slot::Occupied<'s, B>);

    fn next(&mut self) -> Option<Self::Item> {
        let (target, slot) = self.0.next()?;
        Some((target.slot, target.epoch, slot))
    }
}

pub struct Place<'s, 'd, Tag: route::Tag, B: 'd, J>(
    flight::Grant<'s, 'd, B, J>,
    marker::PhantomData<Tag>,
);

impl<'s, 'd, Tag: route::Tag, B: 'd, J> Place<'s, 'd, Tag, B, J> {
    pub fn slot(&self) -> SlotIndex {
        SlotIndex::from(self.0.index())
    }

    pub(in crate::driver::retained) fn send<'q>(
        self,
        target: route::Operation<'d, Tag, Send>,
        filled: slot::Occupied<'s, B, J>,
        issuer: &Permit<'q, 'd>,
    ) -> flight::Ready<'s, 'q, 'd, B, J> {
        let mut target = Target::new(target);
        target.kind = Native::SendOwned;
        self.0.stage(target, filled, issuer)
    }
}
