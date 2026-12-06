use crate::{
    Backend,
    driver::{
        Key,
        engine::{Engine, Identity},
    },
};
use dope_sys::{
    engine::{admit::Context, ring},
    io::{
        reactor::{
            Full,
            submit::{self, Control, Queue as _, Ready as _},
        },
        request,
    },
    ring::ready::Ready as _,
    table::{
        self,
        reclaim::{Item, Kind, View},
        token::{Close as _, Codec, host},
    },
};
use std::{convert::Infallible, iter, task};

/// A queued retirement remains owned until the tuning terminal clears its state.
/// Cancellation replies may permit retries; only that retirement can request
/// them. Native close cannot recycle the slot before the terminal clears it.
impl<'d, C, V, const N: usize> table::Retire<'d, V> for Engine<C>
where
    C: ring::Context<Tuning = crate::driver::raw::Table<Key<<C as ring::Context>::Token>, N>>
        + Context<Native = Backend>,
    V: View<
            Slot = <C::Inputs as request::Context>::Target,
            Close = <Identity<C> as host::Context>::Close<'d>,
            Retire = <Identity<C> as host::Context>::Retire<'d>,
        >,
    <Identity<C> as host::Context>::Close<'d>: Item<Slot = V::Slot, Flight = V::Flight>,
    <Identity<C> as host::Context>::Retire<'d>: Item<Slot = V::Slot, Flight = V::Flight>,
{
    type Output = iter::Empty<Infallible>;

    fn retire<'a>(
        &'a mut self,
        pending: Kind<V::Close, V::Retire>,
        view: V,
    ) -> task::Poll<Self::Output>
    where
        'd: 'a,
    {
        let slot = match &pending {
            Kind::Close(item) => item.slot(),
            Kind::Retire(item) => item.slot(),
        };
        let target = <Backend as request::Source<C::Inputs>>::target(slot);
        match self.tuning.retirement(target) {
            crate::driver::raw::Retirement::Ready => {}
            crate::driver::raw::Retirement::Pending => return task::Poll::Pending,
            crate::driver::raw::Retirement::Cancel(chain) => {
                return match chain.try_submit(self.ring.submission()) {
                    Ok(()) | Err(Full) => task::Poll::Pending,
                };
            }
        }
        match pending {
            Kind::Close(item) => {
                let token = C::Token::close(<C::Token as Codec>::Close::new(&item));
                let entries = [
                    Backend::shutdown(target, C::Token::prepare()),
                    Backend::close(target, token),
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
                let entry = Backend::close(target, token);
                let ready = match self.ring.submission().try_one() {
                    Ok(ready) => ready,
                    Err(Full) => return task::Poll::Pending,
                };
                submit::raw::Vacancy::prepare(ready, &entry).push();
                view.submitted(item.submit());
            }
        }
        task::Poll::Ready(iter::empty())
    }
}
