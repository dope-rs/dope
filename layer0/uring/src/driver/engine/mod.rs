use std::{convert::Infallible, num, os::fd, task};

use dope_sys::{
    engine,
    engine::{ring, shutdown::Shutdown},
    io::{
        Close,
        reactor::{
            Full, complete, submit,
            submit::{Control as _, Queue as _, Ready as _},
        },
        request,
    },
    memory,
    memory::buffer::provided,
    ring::{ready, ready::Ready as _},
    table,
    table::{
        closed,
        reclaim::{Item, Kind, View},
        token::{Close as _, Codec, Tuning, host},
    },
};
use engine::admit::{self, Admit, Backend, Context};
use o3::base::num::bounded;

use crate::{
    Uring,
    driver::{Closing, Key, shutdown, tuning, tuning::Progress as _},
    reactor::{ring::Ready, sq},
};

type Identity<T> = <T as Codec>::Context;

/// The registered ring keeps every pinned option value alive until teardown.
pub struct Engine<C: ring::Context> {
    pub(in crate::driver) ring: Ready<C::Token, C::Layout>,
    pub(in crate::driver) tuning: C::Tuning,
}

impl<C: ring::Context> engine::Buffer for Engine<C> {
    type Layout = C::Layout;
    type Token = <Uring as provided::Source>::Complete<<C::Layout as memory::raw::Receive>::Extent>;
    type Context = <Uring as provided::Source>::Context<C::Layout>;
}

impl<C, O, H: fd::AsFd> engine::Install<O, H> for Engine<C>
where
    C: ring::Context + Context<Native = Uring>,
    O: Into<<C::Inputs as request::Context>::Target>,
{
    type Error = <Ready<C::Token, C::Layout> as ready::Ready>::InstallError;

    fn install(&mut self, slot: O, handle: H) -> Result<(), Self::Error> {
        self.ring.install(
            <Uring as request::Source<C::Inputs>>::target(slot.into()),
            fd::AsFd::as_fd(&handle),
        )
    }
}

impl<C: ring::Context> ring::Backend<C> for Engine<C> {
    type Ring = Ready<C::Token, C::Layout>;

    fn new(ring: Self::Ring, tuning: C::Tuning) -> Self {
        Self { ring, tuning }
    }

    fn ring(&mut self) -> &mut Self::Ring {
        &mut self.ring
    }

    fn tuning(&mut self) -> &mut C::Tuning {
        &mut self.tuning
    }

    fn split(&mut self) -> (&mut Self::Ring, &mut C::Tuning) {
        (&mut self.ring, &mut self.tuning)
    }
}

impl<C> Admit<C> for Engine<C>
where
    C: ring::Context + Context<Native = Uring, Key = Key<C::Token>>,
{
    type Admission<'a>
        = sq::raw::Vacancy<'a, C::Token>
    where
        Self: 'a;

    fn try_admit(&mut self) -> Result<Self::Admission<'_>, Full> {
        self.ring.submission().try_one()
    }
}

impl<C> Backend<C> for Engine<C>
where
    C: ring::Context + Context<Native = Uring, Key = Key<C::Token>>,
    C::Tuning: tuning::Progress<C::Token>,
{
    fn try_cancel<const FAMILY: u8>(
        &mut self,
        key: C::Key,
        pending: bool,
        slot: Option<&<C::Inputs as request::Context>::Target>,
    ) -> Result<admit::Cancelled, admit::Error<Infallible>> {
        if !pending {
            return Ok(admit::Cancelled::Completed);
        }
        let vacant = self
            .ring
            .submission()
            .try_one()
            .map_err(admit::Error::Full)?;
        if let Some(slot) = slot {
            let slot = <Uring as request::Source<C::Inputs>>::target(*slot);
            if let Some(stopped) = self.tuning.cancel_at(slot, Some(key)) {
                let index: <Identity<C::Token> as table::token::Context>::Slot =
                    bounded::raw::U32::clamp(slot.index() as usize).into();
                let control = <C::Token as Codec>::Tuning::new(index);
                let target = C::Token::tuning(control);
                let complete = C::Token::cancel_tune(control);
                *stopped = true;
                vacant.cancel::<true>(target, complete);
                return Ok(admit::Cancelled::Submitted);
            }
        }
        vacant.cancel::<false>(C::Token::flight(key), C::Token::cancel_key(key));
        Ok(admit::Cancelled::Submitted)
    }
}

impl<C, S> engine::Cancel<S> for Engine<C>
where
    C: ring::Context,
    C::Tuning: tuning::Progress<C::Token>,
    S: Into<num::NonZero<u32>>,
    <C::Token as Codec>::Tuning: Tuning<Slot = S>,
{
    type Permit = ();

    fn cancel(&mut self, _: &Self::Permit, slot: S) -> Result<(), Full> {
        let vacancy = self.ring.submission().try_one()?;
        let target = <C::Token as Codec>::Tuning::new(slot);
        let index: num::NonZero<u32> = target.slot().into();
        let bytes = (index.get() - 1).to_le_bytes();
        let fixed = sq::Fixed::new([bytes[0], bytes[1], bytes[2]]);
        if let Some(stopped) = self.tuning.cancel_at(fixed, None) {
            *stopped = true;
        }
        vacancy.cancel::<true>(C::Token::tuning(target), C::Token::cancel_tune(target));
        Ok(())
    }
}

/// A queued retirement remains owned until the tuning terminal clears its state.
/// Cancellation replies may permit retries; only that retirement can request
/// them. Native close cannot recycle the slot before the terminal clears it.
impl<'d, C, V, const N: usize> table::Retire<'d, V> for Engine<C>
where
    C: ring::Context<Tuning = tuning::Table<Key<<C as ring::Context>::Token>, N>>
        + Context<Native = Uring>,
    V: View<
            Slot = <C::Inputs as request::Context>::Target,
            Close = <Identity<C::Token> as host::Context>::Close<'d>,
            Retire = <Identity<C::Token> as host::Context>::Retire<'d>,
        >,
    <Identity<C::Token> as host::Context>::Close<'d>: Item<Slot = V::Slot, Flight = V::Flight>,
    <Identity<C::Token> as host::Context>::Retire<'d>: Item<Slot = V::Slot, Flight = V::Flight>,
{
    type Output = closed::Submitted;

    fn retire<'a>(
        &'a mut self,
        pending: Kind<V::Close, V::Retire>,
        view: V,
    ) -> task::Poll<Self::Output>
    where
        'd: 'a,
    {
        use crate::driver::tuning::Retirement;
        let slot = match &pending {
            Kind::Close(item) => item.slot(),
            Kind::Retire(item) => item.slot(),
        };
        let target = <Uring as request::Source<C::Inputs>>::target(slot);
        match self.tuning.retirement(target) {
            Retirement::Ready => {}
            Retirement::Pending => return task::Poll::Pending,
            Retirement::Cancel(chain) => {
                return match chain.try_submit(self.ring.submission()) {
                    Ok(()) | Err(Full) => task::Poll::Pending,
                };
            }
        }
        match pending {
            Kind::Close(item) => {
                let token = C::Token::close(<C::Token as Codec>::Close::new(&item));
                let entries = [
                    Uring::shutdown(target, C::Token::prepare()),
                    Uring::close(target, token),
                ];
                let ready = match self.ring.submission().prepare(&entries) {
                    Ok(ready) => ready,
                    Err(Full) => return task::Poll::Pending,
                };
                ready.push();
                view.submitted(item.submit());
            }
            Kind::Retire(item) => {
                let token = C::Token::close(<C::Token as Codec>::Close::retire(&item));
                let entry = Uring::close(target, token);
                let ready = match self.ring.submission().try_one() {
                    Ok(ready) => ready,
                    Err(Full) => return task::Poll::Pending,
                };
                submit::raw::Vacancy::prepare(ready, &entry).push();
                view.submitted(item.submit());
            }
        }
        task::Poll::Ready(closed::Submitted)
    }
}

impl<C: ring::Context> complete::Observe for Engine<C> {
    type Observation = C::Observation;
}

impl<C: ring::Context> Close for Engine<C> {
    type State = Closing<C>;

    fn try_close(self) -> Result<(), Self::State> {
        let Self { ring, tuning } = self;
        match ring.try_close() {
            Ok(()) => Ok(()),
            Err(ring) => Err(Closing::<C>::new(ring, tuning)),
        }
    }
}

impl<C: ring::Context> Shutdown for Engine<C> {
    type State = shutdown::Shutdown<C>;

    fn try_shutdown(self, context: <Self as engine::Buffer>::Context) -> Result<(), Self::State> {
        use dope_sys::probe::Stopped;

        use crate::driver::shutdown::Shutdown;

        let (context, ()) = Stopped::attach(context, self.try_close())?;
        context.try_close().map_err(Shutdown::Context)
    }
}

mod raw;

impl<C: ring::Context> Engine<C> {
    /// Accepted slots belong to the kernel; no local availability proof exists.
    pub const fn has_local_accept_capacity(&self) -> bool {
        false
    }
}
