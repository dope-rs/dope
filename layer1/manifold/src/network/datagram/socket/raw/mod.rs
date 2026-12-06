use dope_core::driver::retained::flight;
use dope_core::{
    dope_sys::io::reactor::event::{Report, kind},
    driver::retained::flight::storage,
    io::event::net::Owned,
};
use std::{borrow::Borrow as _, marker::PhantomData, net::SocketAddr, ops, pin};

use dope_core::{
    driver::{
        life, result,
        route::{self, Identity, lease},
        schedule::{self, app, ready},
    },
    io::{datagram::source, event, fd::handles},
};
use o3::{
    base::cell::region,
    buffer::{self, pool, storage::provided},
    mem::{self, slot},
};
use send::{flights, owners};

use crate::network::datagram::{
    Delivery, Rejected, Tag, packet, send,
    socket::{Receive, Step},
};

mod sender;
pub use sender::Sender;

#[pin_project::pin_project(!Unpin, PinnedDrop)]
pub struct State<'d, ID: Identity, B = pool::Cursor, M: send::Mode = send::Plain> {
    #[pin]
    pub(in crate::network::datagram) receive: Receive<'d, ID>,
    pub(in crate::network::datagram) retention: packet::Retainer<'d>,
    pub(in crate::network::datagram) recv_flights: flight::raw::Slots<'d, Tag<ID, kind::Recv>>,
    pub(in crate::network::datagram) sender: Sender<'d, ID, B, M>,
    pub(in crate::network::datagram) binding: lease::Owner<'d, ID, handles::Datagram<'d>>,
    pub(in crate::network::datagram) bound_addr: SocketAddr,
    pub(in crate::network::datagram) priority: Step,
}

#[pin_project::pinned_drop]
impl<ID: Identity, B, M: send::Mode> PinnedDrop for State<'_, ID, B, M> {
    fn drop(self: pin::Pin<&mut Self>) {
        let this = self.as_ref().get_ref();
        this.binding.advance_to(this.sender.generation());
    }
}

impl<'d, ID: Identity, B: buffer::raw::Source, M: send::Segmented> State<'d, ID, B, M> {
    pub fn queue_to<P>(
        self: pin::Pin<&mut Self>,
        data: P,
        addr: M::Address,
    ) -> Result<owners::Queued<'d, ID>, Rejected<P>>
    where
        P: buffer::Residency + buffer::raw::Source + mem::raw::Convert<B>,
    {
        self.project()
            .sender
            .buffer(data, *addr.borrow(), M::control(addr, None))
    }
}

impl<'d, ID: Identity, M: send::Segmented> State<'d, ID, crate::Received<'d>, M> {
    pub fn queue_packet<'turn>(
        self: pin::Pin<&mut Self>,
        packet: packet::Packet<'turn, 'd>,
        addr: M::Address,
    ) -> Result<(), Rejected<packet::Packet<'turn, 'd>>> {
        self.project()
            .sender
            .try_receive(packet, *addr.borrow(), M::control(addr, None))
    }
}

impl<ID: Identity, B: buffer::Residency + buffer::raw::Source> State<'_, ID, B, send::Sourced> {
    /// Queues bytes using the source and peer selected together during setup.
    pub fn queue(
        self: pin::Pin<&mut Self>,
        data: B,
        source: source::Source,
    ) -> Result<(), Rejected<B>> {
        self.project()
            .sender
            .buffer(data, source.peer(), source.control())?;
        Ok(())
    }
}

impl<'d, ID: Identity, B: buffer::raw::Source, M: send::Mode> State<'d, ID, B, M> {
    pub fn retainer(&self) -> packet::Retainer<'d> {
        self.retention
    }

    pub fn wake_target(self: pin::Pin<&Self>) -> ready::Target<'d> {
        self.get_ref().binding.ready_handle().target()
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.bound_addr
    }

    pub fn receive(self: pin::Pin<&mut Self>) -> pin::Pin<&mut Receive<'d, ID>> {
        self.project().receive
    }

    pub fn sender(&self) -> &Sender<'d, ID, B, M> {
        &self.sender
    }

    pub fn sender_mut(self: pin::Pin<&mut Self>) -> &mut Sender<'d, ID, B, M> {
        self.project().sender
    }

    pub fn settle<'slot, 'event>(
        self: pin::Pin<&'slot mut Self>,
        done: event::Member<'event, 'd, Owned<'d>, PhantomData<ID>>,
    ) -> Delivery<'event, 'd, ID, (send::Outcome, slot::Occupied<'slot, send::Payload<B>>)> {
        let outcome = done.get().outcome().into();
        let sender = self.project().sender;
        let entry = match sender.flights.complete(done) {
            Ok(Some(entry)) => entry,
            Ok(None) => return ops::ControlFlow::Continue(None),
            Err(done) => return ops::ControlFlow::Break(done.dispatch()),
        };
        let entry = storage::raw::Retiring::take(entry);
        ops::ControlFlow::Continue(Some(flights::retire::<B, M>(
            entry,
            &mut sender.live,
            outcome,
        )))
    }

    pub fn progress(
        &self,
        region: &region::Token<region::Identity<'d>>,
        mut state: Option<&mut schedule::Waits<'d>>,
    ) -> ops::ControlFlow<()> {
        self.sender.progress(region, state.as_deref_mut())?;
        self.receive.progress(region, state)
    }

    pub fn steps(self: pin::Pin<&mut Self>, work: app::Work<'_, 'd>) -> [Step; 3] {
        let this = self.project();
        let first = *this.priority;
        if work.remaining() != 0 {
            *this.priority = first.next();
        }
        [first, first.next(), first.next().next()]
    }

    /// # Safety
    /// Retain this exact installed socket until terminal completion or native quiescence.
    pub unsafe fn arm(
        mut self: pin::Pin<&mut Self>,
        work: app::Work<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), result::SubmitError> {
        let this = self.as_mut().project();
        let result = this
            .receive
            .arm(this.binding, this.recv_flights, work, driver.context());
        if let Err(error) = result {
            self.fail(error, &mut *driver);
        }
        result
    }

    /// # Safety
    /// Retain this exact installed socket and its submitted storage through completion or quiescence.
    pub unsafe fn send(
        mut self: pin::Pin<&mut Self>,
        work: app::Work<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Option<send::Transfer<'d, ID>>, result::SubmitError> {
        let this = self.as_mut().project();
        // SAFETY: the installed socket owns this sender and its bound descriptor.
        let result = unsafe { this.sender.send(this.binding, work, driver.context()) };
        if let Err(error) = result {
            self.fail(error, &mut *driver);
        }
        result
    }

    fn fail(
        self: pin::Pin<&mut Self>,
        error: result::SubmitError,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let this = self.project();
        this.sender.phase.fail(error);
        this.receive.stop(&mut *driver);
    }

    pub fn stop(
        self: pin::Pin<&mut Self>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let this = self.project();
        this.sender.phase.stop();
        this.receive.stop(&mut *driver);
    }
}

const _: () = assert!(
    size_of::<lease::Owner<'static, route::KeyTag<0>, handles::Datagram<'static>>>()
        == size_of::<(
            lease::Owner<'static, route::KeyTag<0>>,
            handles::Datagram<'static>
        )>()
);

// SAFETY: restriction changes only the original view; the packet retains its
// driver lifetime, dispatch turn, and thread-bound owner through empty selections.
unsafe impl<'d, T: provided::Mutable<'d> + buffer::raw::Store> buffer::raw::Store
    for packet::Packet<'_, 'd, T>
{
    fn restrict(slice: buffer::raw::Input<&mut Self, ops::Range<usize>>) {
        let (packet, range) = slice.into_parts();
        // SAFETY: view is this packet's exact current extent and original owner.
        T::project(unsafe { buffer::raw::Input::from_parts(&mut packet.view, range) });
    }
}
