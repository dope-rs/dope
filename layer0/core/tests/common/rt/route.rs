use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::io::event::Dispatch;
use std::{cell::Cell, marker::PhantomData, ops::ControlFlow, pin::Pin, task::Poll, time::Instant};

use dope_core::{
    driver::{
        life::{self, finish},
        route::KeyTag,
        schedule,
        settings::Routes,
    },
    executor::{self, root},
    io::{datagram, event, fd::handles::Datagram},
};
use dope_sys::io::socket::route::selector::Selector;

pub const SELECTOR: Selector = Selector::fixed::<0, 0x80, 1, 10, 5, 9, 6, 16>();

pub struct Packet {
    pub bytes: Vec<u8>,
    pub worker: Option<usize>,
    pub broadcast: bool,
}

pub struct Received<'a, 'd> {
    pub sockets: Vec<Datagram<'d>>,
    pub packet: &'a Cell<Option<(usize, datagram::Decoded<'d>)>>,
    pub seen: &'a Cell<usize>,
}

impl<'d> executor::raw::Layout<'d> for Received<'_, 'd> {
    type Scope = PhantomData<KeyTag<7>>;
    type ParkPlan = ();
}

// SAFETY: all adopted members and their receive storage stay with the same
// installed driver generation until every native owner is quiescent.
unsafe impl<'d> executor::raw::App<'d> for Received<'_, 'd> {
    const ROUTES: Routes = Routes::singleton::<KeyTag<7>>();
    fn dispatch<'event>(
        this: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let member = match event.select() {
            event::Selected::RecvData(member) => member,
            other => return ControlFlow::Break(other.dispatch()),
        };
        let (done, _) = member.take();
        let (target, _, buffer) = done.into_batch();
        let decoded = datagram::Decoded::decode(buffer);
        this.packet
            .set(Some((target.slot().index().get() as usize, decoded)));
        this.seen.set(this.seen.get() + 1);
        ControlFlow::Continue(())
    }

    fn finish(
        this: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        _: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        this.get_mut().sockets.clear();
    }
}

pub struct Window<'a> {
    pub seen: &'a Cell<usize>,
    pub deadline: Instant,
}

impl<'d> root::Root<'d> for Window<'_> {
    type Output = ();
    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<()> {
        let (this, wake, _, _) = context.into_parts();
        if this.seen.get() != 0 || Instant::now() >= this.deadline {
            Poll::Ready(())
        } else {
            wake.wake();
            Poll::Pending
        }
    }
}
