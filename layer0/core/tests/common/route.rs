use dope_core::io::event::Dispatch;
use std::{cell::Cell, marker::PhantomData, ops::ControlFlow, pin::Pin, task::Poll, time::Instant};

use dope_core::{
    driver::route::KeyTag,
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

impl<'d> executor::Observer<'d> for Received<'_, 'd> {
    type Scope = PhantomData<KeyTag<7>>;

    fn receive<'event>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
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
