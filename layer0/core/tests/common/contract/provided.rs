use crate::common::{Reported, Shared};
use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::{
    BranchError,
    driver::route::KeyTag,
    executor,
    io::{
        event::{Dispatch, Selected},
        fd::handles::Descriptor,
    },
};
use dope_test::harness::observe::Trace;
use o3::buffer::{
    resident::Budget,
    storage::provided::{self, account, view},
};
use std::{cell, marker::PhantomData, mem, ops::ControlFlow, pin::Pin};

#[derive(Debug, PartialEq, Eq)]
pub enum Event {
    Sent,
    Canceled,
    Dropped(usize),
}

pub struct Payload<'a> {
    pub bytes: Vec<u8>,
    pub order: &'a Trace<Event, 3>,
}

impl Payload<'_> {
    pub fn try_charge<'d>(
        self,
        slot: provided::raw::Vacant<'d, Self>,
        resident: u32,
        budget: Budget<'d, ((), ())>,
    ) -> Result<impl AsRef<[u8]>, BranchError<view::LengthError, account::Cause>> {
        slot.try_insert(self, resident)
            .map_err(|error| BranchError::First(error.discard()))?
            .bill::<provided::raw::Paid<_>>()
            .into_shared()
            .try_account(budget)
            .map_err(BranchError::Second)
    }
}

impl AsMut<[u8]> for Payload<'_> {
    fn as_mut(&mut self) -> &mut [u8] {
        &mut self.bytes
    }
}

impl Drop for Payload<'_> {
    fn drop(&mut self) {
        self.order.record(Event::Dropped(self.bytes.len()));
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
    pub budget: Budget<'d, ((), ())>,
    pub account: cell::Cell<Option<Result<usize, account::Error>>>,
}

impl<'d> executor::Observer<'d> for Forgotten<'_, 'd> {
    type Scope = PhantomData<KeyTag<1>>;

    fn receive<'event>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        use o3::buffer::raw::Freeze as _;

        let member = match event.select() {
            Selected::RecvData(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        let (done, _) = member.take();
        let (_, _, owner) = done.into_batch();
        assert_eq!(owner.as_ref(), b"retained");
        let result = this.retain(owner.freeze());
        assert!(this.account.replace(Some(result)).is_none());
        this.count.set(this.count.get() + 1);
        ControlFlow::Continue(())
    }
}

impl<'d> Forgotten<'_, 'd> {
    fn retain(&self, shared: Shared<'d>) -> Result<usize, account::Error> {
        use dope_core::io::transfer::Length as _;
        use o3::buffer::Residency as _;

        let resident = shared.resident();
        assert!(resident >= shared.len().into_raw());
        let budget = self.budget;
        assert_eq!(budget.capacity(), resident);
        let shared = shared.bill::<provided::raw::Paid<_>>();
        let held = shared.try_get(1..7, budget)?;
        let alias = held
            .try_clone()
            .map_err(account::Cause::Retain)
            .map_err(account::Error::Account)?;
        assert_eq!(held.resident(), resident);
        assert_eq!(budget.resident(), resident);
        mem::forget(alias);
        mem::forget(held);
        mem::forget(shared);
        Ok(resident)
    }
}
