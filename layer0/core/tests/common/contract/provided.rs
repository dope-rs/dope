use crate::common::{Reported, Shared};
use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::driver::storage::{Exhausted, resident::Alloc};
use dope_core::{
    driver::{life::Lifecycle, route::KeyTag, schedule::Turn, settings::Routes},
    executor,
    io::{
        event::{Dispatch, Selected},
        fd::handles::Descriptor,
    },
};
use dope_test::harness::observe::Trace;
use o3::{
    base::Either,
    buffer::{resident::Budget, storage::provided::account},
};
use std::{cell, marker::PhantomData, mem, ops::ControlFlow, pin::Pin};

#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Sent,
    Canceled,
    Dropped,
}

pub struct Payload<'a> {
    pub bytes: Vec<u8>,
    pub order: &'a Trace<Event, 3>,
}

impl AsMut<[u8]> for Payload<'_> {
    fn as_mut(&mut self) -> &mut [u8] {
        &mut self.bytes
    }
}

impl Drop for Payload<'_> {
    fn drop(&mut self) {
        self.order.record(Event::Dropped);
    }
}

pub struct IoReport<'a>(pub &'a Trace<Event, 3>);

impl Report for IoReport<'_> {
    type Event = Reported;

    fn report(&mut self, event: Reported) {
        use dope_core::dope_sys::io::reactor::event::Reclaimed;
        let value = match event {
            Reclaimed::Send { result, .. } => {
                assert!(
                    matches!(result, Ok(sent) if sent.into_raw() == 8),
                    "{result:?}"
                );
                Event::Sent
            }
            Reclaimed::Recv { result, .. } => {
                assert_eq!(result, Err(dope_core::Errno::CANCELED));
                Event::Canceled
            }
            _ => return,
        };
        self.0.record(value);
    }
}

pub struct Forgotten<'a, 'd> {
    pub socket: Descriptor<'d>,
    pub count: &'a cell::Cell<usize>,
    pub account: Option<Result<(Budget<'d>, usize), Either<Exhausted, account::Error>>>,
}

impl<'d> executor::raw::Layout<'d> for Forgotten<'_, 'd> {
    type Scope = PhantomData<KeyTag<1>>;
    type ParkPlan = ();
}

// SAFETY: this owner retains the receive descriptor and its accounting until
// the same installed application has completed native quiescence.
unsafe impl<'d> executor::raw::App<'d> for Forgotten<'_, 'd> {
    const ROUTES: Routes = Routes::singleton::<KeyTag<1>>();

    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: Turn<'_, 'd>,
        driver: &mut Lifecycle<'d, impl Report<Event = Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            Selected::RecvData(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        let (done, _) = member.take();
        let (_, _, owner) = done.into_batch();
        assert_eq!(owner.as_ref(), b"retained");
        let result = Self::retain(owner.into(), driver.context().storage().allocator());
        let this = this.get_mut();
        assert!(this.account.replace(result).is_none());
        this.count.set(this.count.get() + 1);
        ControlFlow::Continue(())
    }
}

impl<'d> Forgotten<'_, 'd> {
    fn retain(
        shared: Shared<'d>,
        alloc: Alloc<'d>,
    ) -> Result<(Budget<'d>, usize), Either<Exhausted, account::Error>> {
        use dope_core::io::transfer::Length as _;
        use o3::buffer::Residency as _;

        let resident = shared.resident();
        assert!(resident >= shared.len().into_raw());
        let budget = alloc.try_budget(resident).map_err(Either::Left)?;
        let held = shared.try_get(1..7, &budget).map_err(Either::Right)?;
        let alias = held
            .try_clone()
            .map_err(account::Cause::Retain)
            .map_err(account::Error::Account)
            .map_err(Either::Right)?;
        assert_eq!(held.resident(), resident);
        assert_eq!(budget.resident(), resident);
        mem::forget(alias);
        mem::forget(held);
        mem::forget(shared);
        Ok((budget, resident))
    }
}
