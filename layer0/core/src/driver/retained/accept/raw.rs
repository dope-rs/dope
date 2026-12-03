use dope_sys::io::reactor::event::kind;
use dope_sys::io::socket::addr::{Length, Storage};
use dope_sys::table::Slots as _;

use crate::{
    driver,
    driver::{
        retained::flight,
        retained::{accept, arm},
        route,
    },
    io::fd::handles,
};

#[must_use]
pub struct Arming<'a, 'd, Tag>
where
    Tag: route::Tag<Class = kind::Accept>,
{
    entry: accept::Entry<'a, 'd, Tag>,
}

impl<'a, 'd, Tag> Arming<'a, 'd, Tag>
where
    Tag: route::Tag<Class = kind::Accept>,
{
    pub(super) fn new(entry: accept::Entry<'a, 'd, Tag>) -> Self {
        Self { entry }
    }

    /// # Safety
    /// `fd` and `slots` belong to `driver`. Retain this pinned lane and descriptor
    /// through terminal completion or quiescence.
    pub unsafe fn submit(
        mut self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, Tag>,
        fd: &handles::Descriptor<'d>,
    ) -> arm::Submission
    where
        'd: 'a,
    {
        if !matches!(
            accept::Readiness::from(driver.driver_ref()),
            accept::Readiness::Ready
        ) {
            return arm::Submission::Deferred;
        }
        let lane = self.entry.lane.as_mut().project();
        let peer = lane.addr.get_mut();
        *peer = Storage::<Length>::empty();
        let closed = driver.driver_ref().descriptors().retirement().completed();
        // SAFETY: the caller retains this exact pinned lane through terminal
        // completion or owner quiescence.
        let flight = unsafe { slots.try_accept(&mut *driver, fd, peer, lane.state.operation()) };
        self.entry.apply(flight, closed)
    }
}
