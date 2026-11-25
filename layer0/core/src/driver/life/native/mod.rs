use std::mem;

use dope_sys::{
    engine,
    engine::admit,
    io::{
        reactor::Full,
        request::Source,
        socket::option::{tuning, tuning::device},
    },
    kernel,
    memory::buffer,
    table::permit::Queue as _,
};
use o3::depot::arena::slab::Vacancy;
use schedule::state::scope;

use crate::{
    Engine, driver,
    driver::{
        life,
        life::native::{request::permits, resolver::Resolver},
        receive, result,
        retained::{flight, flight::cancel},
        route,
        route::{indices, kind},
        schedule,
    },
    io::{
        fd::handles,
        socket::{install::slot, option, peer, pending},
    },
};

pub(crate) mod create;
pub(in crate::driver) mod drain;
pub(crate) mod host;
pub(crate) mod request;
pub(crate) mod resolver;
mod retired;

/// Exclusive native authority borrowed from one driver-local scope.
///
/// Its parts can only enter native code through the same `Local` root.
#[repr(transparent)]
pub(crate) struct Access<'a, 'd> {
    local: &'a mut life::Local<'d>,
}

impl<'a, 'd> Access<'a, 'd> {
    pub(in crate::driver) fn new(local: &'a mut life::Local<'d>) -> Self {
        Self { local }
    }

    pub(crate) fn with_admission<R>(
        self,
        use_permit: impl FnOnce(permits::Admission<'a, 'd>) -> R,
    ) -> Result<R, Full> {
        permits::Admission::try_with(
            &mut self.local.backend,
            route::Brand::new(self.local.driver.brand),
            use_permit,
        )
        .inspect_err(|_| self.local.retry = true)
    }

    pub(crate) fn try_cancel<C: kind::Class>(
        self,
        flight: &mut flight::Flight<'d, C>,
    ) -> Result<admit::Cancelled, cancel::Error> {
        let echo = flight.key();
        let pending = flight.is_pending();
        match C::KIND {
            kind::Kind::Accept => self.cancel::<0>(echo, pending, None),
            kind::Kind::Recv => self.cancel::<1>(echo, pending, None),
            kind::Kind::Send | kind::Kind::Connect => self.cancel::<2>(echo, pending, None),
            kind::Kind::Unspecified
            | kind::Kind::Socket
            | kind::Kind::Shutdown
            | kind::Kind::Open
            | kind::Kind::OneShot
            | kind::Kind::TaskQueue
            | kind::Kind::Tuning
            | kind::Kind::Write
            | kind::Kind::Read
            | kind::Kind::Sync => self.cancel::<3>(echo, pending, None),
        }
    }

    pub(crate) fn try_stop_at(
        self,
        flight: &mut flight::Flight<'d, kind::Connect>,
        fd: &handles::Descriptor<'d>,
    ) -> Result<admit::Cancelled, cancel::Error> {
        self.cancel::<2>(flight.key(), flight.is_pending(), Some(fd.slot()))
    }

    fn cancel<const FAMILY: u8>(
        self,
        echo: flight::raw::Echo,
        pending: bool,
        slot: Option<handles::PhysicalSlot>,
    ) -> Result<admit::Cancelled, cancel::Error> {
        let result = admit::Backend::try_cancel::<FAMILY>(
            &mut *self.local.backend,
            echo,
            pending,
            slot.as_ref(),
        );
        if matches!(result, Err(admit::Error::Full(_))) {
            self.local.retry = true;
        }
        result
    }

    fn submitted<T>(
        &mut self,
        result: Result<T, device::Failure<handles::Descriptor<'d>, Vacancy>>,
    ) -> Result<T, pending::Rejection<'d>> {
        result.map_err(|error| {
            if matches!(&error, device::Failure::Reserve(tuning::Error::Full(..))) {
                self.local.retry = true;
            }
            error.into()
        })
    }

    pub(crate) fn resolve(self) -> Resolver<'a, 'd> {
        Resolver::new(self.local)
    }

    pub(crate) fn reclaim(&mut self, limit: usize) {
        let driver = self.local.driver;
        let owners = driver.owners();
        let mut count = 0;
        while count < limit {
            let Some(token) = owners.pop_returned() else {
                break;
            };
            // SAFETY: Local pairs this backend with its branded receive owners.
            // pop_returned transfers the unique slot after its last projection.
            unsafe { buffer::raw::Release::release(&mut *self.local.backend, token) };
            count += 1;
        }
        if count != 0
            && let Ok(permit) = crate::Permits::try_acquire()
        {
            receive::Proof::release(&permit, driver.exhausted(), driver);
        }
    }

    pub(crate) fn install<H, E>(
        self,
        hold: slot::Reserved<'d>,
        handle: H,
    ) -> Result<handles::Descriptor<'d>, result::Kernel>
    where
        Engine: engine::Install<handles::OwnedSlot, H, Error = E>,
        E: Into<<crate::Backend as kernel::Source>::Failure<indices::SlotIndex>>,
    {
        let state = &mut *self.local.backend;
        let slot = handles::OwnedSlot::from(hold.slot());
        if let Err(error) = engine::Install::install(state, slot, handle) {
            drop(hold);
            let cause: <crate::Backend as kernel::Source>::Failure<indices::SlotIndex> =
                error.into();
            return Err(result::Kernel::native(cause));
        }
        let (driver, slot) = hold.commit();
        Ok(handles::Descriptor::from_slot(slot, driver))
    }
}

const _: () = {
    assert!(mem::size_of::<Access<'static, 'static>>() == mem::size_of::<usize>());
};

impl AsMut<Engine> for Access<'_, '_> {
    fn as_mut(&mut self) -> &mut Engine {
        &mut self.local.backend
    }
}

/// Owns the routed option request throughout native application and settlement.
pub(crate) struct Apply<'a, 'd, Tag, V: Value = ()>
where
    Tag: route::Tag + route::Select<kind::Tuning>,
    'd: 'a,
{
    native: Access<'a, 'd>,
    slots: &'a flight::Slots<'d, Tag>,
    target: route::Target<'d, Tag>,
    fd: handles::Descriptor<'d>,
    opts: V::Options,
}

pub(crate) trait Value: Sized {
    type Options;
    type Output<'d>;

    fn options(value: &Self::Options) -> Option<option::NonEmpty<'_>>;
    fn finish<'d>(
        value: device::Finish<
            handles::Descriptor<'d>,
            flight::Reserved<'d, kind::Tuning>,
            <Engine as engine::Cancel<indices::SlotIndex>>::Permit,
            Self,
        >,
    ) -> Self::Output<'d>;
}

impl Value for () {
    type Options = option::Set;
    type Output<'d> = option::Tuning<'d>;

    fn options(value: &Self::Options) -> Option<option::NonEmpty<'_>> {
        value.non_empty()
    }

    fn finish<'d>(
        value: device::Finish<
            handles::Descriptor<'d>,
            flight::Reserved<'d, kind::Tuning>,
            <Engine as engine::Cancel<indices::SlotIndex>>::Permit,
        >,
    ) -> Self::Output<'d> {
        pending::Tuning::from_native(value)
    }
}

impl Value for u32 {
    type Options = ();
    type Output<'d> = peer::Query<'d>;

    fn options(_: &Self::Options) -> Option<option::NonEmpty<'_>> {
        None
    }

    fn finish<'d>(
        value: device::Finish<
            handles::Descriptor<'d>,
            flight::Reserved<'d, kind::Tuning>,
            <Engine as engine::Cancel<indices::SlotIndex>>::Permit,
            Self,
        >,
    ) -> Self::Output<'d> {
        peer::Query::from_native(value)
    }
}

impl<'a, 'd, Tag, V: Value> Apply<'a, 'd, Tag, V>
where
    Tag: route::Tag + route::Select<kind::Tuning>,
    'd: 'a,
{
    pub(crate) fn new(
        native: Access<'a, 'd>,
        slots: &'a flight::Slots<'d, Tag>,
        target: route::Target<'d, Tag>,
        fd: handles::Descriptor<'d>,
        opts: V::Options,
    ) -> Self {
        Self {
            native,
            slots,
            target,
            fd,
            opts,
        }
    }
}

// SAFETY: Local and the invariant descriptor lifetime bind one driver. Domain
// checked this descriptor's index inside the immutable FileSlots extent; both
// native targets below come from it. A ring backend creates its pinned tuning
// table with that same extent. There pending::Tuning owns the fd until
// cqe::Tuned::complete clears its state before completion. Drop leaves the
// Domain retirement queued while Engine::retire waits for that state's terminal;
// only then may close completion recycle the slot. Readiness options are applied
// synchronously. Local retains the backend throughout both native paths.
unsafe impl<'a, 'd, Tag, B, V: Value> device::raw::Host<B, { option::MAX_STREAM_OPTIONS }>
    for Apply<'a, 'd, Tag, V>
where
    Tag: route::Tag + route::Select<kind::Tuning>,
    'd: 'a,
    Access<'a, 'd>: AsMut<B>,
{
    type File = handles::Descriptor<'d>;
    type Slot = <crate::Backend as Source<request::Context>>::Target;
    type Index = indices::SlotIndex;
    type Reserve = flight::Request<'a, 'd, Tag, kind::Tuning>;
    type Options<'o> = option::NonEmpty<'o>;
    type Permit = <Engine as engine::Cancel<indices::SlotIndex>>::Permit;
    type Value = V;
    type Output = V::Output<'d>;
    type Error = pending::Rejection<'d>;

    fn direct(
        mut self,
        run: impl for<'o> FnOnce(
            &mut B,
            Self::File,
            Self::Slot,
            Option<Self::Options<'o>>,
        ) -> Result<(Self::File, V), (Self::File, dope_sys::Errno)>,
    ) -> Result<Self::Output, Self::Error> {
        let slot = <crate::Backend as Source<request::Context>>::target(self.fd.slot());
        let options = V::options(&self.opts);
        let (fd, value) = run(self.native.as_mut(), self.fd, slot, options)
            .map_err(|(fd, errno)| device::Failure::<_, Vacancy>::Option(fd, errno))?;
        Ok(V::finish(device::Finish::Applied(fd, value)))
    }

    fn with(
        self,
        run: impl for<'o> FnOnce(
            &mut B,
            Self::File,
            Self::Slot,
            Self::Index,
            Option<Self::Options<'o>>,
            Self::Reserve,
        ) -> Result<
            device::Finish<Self::File, flight::Reserved<'d, kind::Tuning>, Self::Permit, V>,
            device::Failure<Self::File, Vacancy>,
        >,
    ) -> Result<Self::Output, Self::Error> {
        let Self {
            mut native,
            slots,
            target,
            fd,
            opts,
        } = self;
        let slot = <crate::Backend as Source<request::Context>>::target(fd.slot());
        let index = fd.index();
        let reserve = flight::Request::new(slots, target.operation::<kind::Tuning>());
        let opts = V::options(&opts);
        let result = run(native.as_mut(), fd, slot, index, opts, reserve);
        Ok(V::finish(native.submitted(result)?))
    }
}

impl<'d> scope::Reactor<'_, 'd> {
    fn share<const N: usize, const I: usize>(&self, cursor: usize) -> usize {
        const {
            assert!(N != 0);
            assert!(I < N);
            assert!(N <= usize::MAX - I);
        }
        let total = self.quota.remaining();
        let base = total / N;
        let extra = total % N;
        let span = (I + N - (cursor % N)) % N;
        base + if span < extra { 1 } else { 0 }
    }

    /// Returns native buffers and notifies current receive waiters.
    pub(in crate::driver) fn reclaim(&self, ctx: &mut driver::Context<'_, 'd>) {
        ctx.native().reclaim(schedule::LIMIT);

        let keep = self.share::<{ scope::REACTORS }, 1>(self.cursor());

        let limit = self.quota.remaining().saturating_sub(keep);
        {
            let mut budget = self.budget::<drain::Lane>(limit);
            drain::Drain::reclaim(ctx, &mut budget);
        }
    }
}
