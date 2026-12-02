use std::{marker::PhantomData, net, ops, pin};

use dope_core::{
    driver,
    driver::{
        life::{self, finish},
        retained::flight,
        route,
        route::{Identity, kind},
        schedule,
        schedule::{app, maint, ready},
    },
    io::{self, datagram, datagram::source, event, fd::handles, recv},
};
use o3::{
    base::cell::region,
    buffer::{self, pool},
};
use send::owners;

use crate::network::datagram::{Rejected, packet, send};

mod priority;
pub(in crate::network::datagram) mod receive;
mod retire;
pub use priority::Step;
pub use receive::Receive;
pub use retire::Drain;
pub(in crate::network::datagram) mod sender;

#[pin_project::pin_project(!Unpin, PinnedDrop)]
pub struct Socket<'d, ID: Identity, B = pool::Cursor, M: send::Mode = send::Plain> {
    #[pin]
    pub(in crate::network::datagram) receive: receive::Receive<'d, ID>,
    pub(in crate::network::datagram) recv_flights:
        flight::Slots<'d, <ID as route::Materialize<kind::Recv>>::With>,
    pub(in crate::network::datagram) sender: sender::Sender<'d, ID, B, M>,
    pub(in crate::network::datagram) binding: route::lease::Owner<'d, ID, handles::Datagram<'d>>,
    pub(in crate::network::datagram) bound_addr: net::SocketAddr,
    pub(in crate::network::datagram) priority: Step,
}

#[pin_project::pinned_drop]
impl<ID: Identity, B, M: send::Mode> PinnedDrop for Socket<'_, ID, B, M> {
    fn drop(self: pin::Pin<&mut Self>) {
        let this = self.as_ref().get_ref();
        this.binding.advance_to(this.sender.next_generation());
    }
}

impl<'d, ID: Identity, B: buffer::raw::Source, M: send::Segmented> Socket<'d, ID, B, M> {
    pub fn queue_to<P>(
        self: pin::Pin<&mut Self>,
        data: P,
        addr: M::Address,
    ) -> Result<owners::Queued<'d, ID>, Rejected<P>>
    where
        P: buffer::Residency + buffer::raw::Source + o3::mem::raw::Convert<B>,
    {
        self.project()
            .sender
            .buffer(data, M::address(&addr), M::control(addr, None))
    }

    /// Queues an admitted datagram owner, returning the same proof on rejection.
    /// The conversion only removes an ownership wrapper after queue admission.
    pub fn queue_payload<P, T>(
        self: pin::Pin<&mut Self>,
        data: P,
        addr: M::Address,
    ) -> Result<owners::Queued<'d, ID>, Rejected<P>>
    where
        P: buffer::Residency + o3::mem::raw::Convert<datagram::Payload<T>>,
        T: o3::mem::raw::Convert<B>,
    {
        self.project().sender.payload(data, addr)
    }
}

impl<'d, ID: Identity, M: send::Segmented> Socket<'d, ID, recv::Lease<'d>, M> {
    pub fn queue_packet<'turn>(
        self: pin::Pin<&mut Self>,
        packet: packet::Packet<'turn, 'd>,
        addr: M::Address,
    ) -> Result<(), Rejected<packet::Packet<'turn, 'd>>> {
        self.project()
            .sender
            .try_receive(
                packet.into_lease(),
                M::address(&addr),
                M::control(addr, None),
            )
            .map_err(|rejected| {
                let (value, cause) = rejected.into_parts();
                Rejected::new(packet::Packet::new(value), cause)
            })
    }
}

impl<'d, ID: Identity, B: buffer::Residency + buffer::raw::Source>
    Socket<'d, ID, B, send::Sourced>
{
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

impl<'d, ID: Identity, B: buffer::raw::Source, M: send::Mode> Socket<'d, ID, B, M> {
    pub fn retainer(self: pin::Pin<&Self>) -> packet::Retainer<'d> {
        self.get_ref().receive.retainer()
    }

    pub fn wake_target(self: pin::Pin<&Self>) -> ready::Target<'d> {
        self.get_ref().receive.wake_target()
    }

    pub fn local_addr(&self) -> net::SocketAddr {
        self.bound_addr
    }

    pub fn residency(&self) -> Option<datagram::Residency> {
        self.receive.residency()
    }

    pub fn receive(self: pin::Pin<&mut Self>) -> pin::Pin<&mut Receive<'d, ID>> {
        self.project().receive
    }

    pub fn release<'event>(
        self: pin::Pin<&mut Self>,
        member: event::Member<'event, 'd, event::net::send::Owned<'d>, PhantomData<ID>>,
    ) -> ops::ControlFlow<event::Dispatch<'event, 'd, PhantomData<ID>>> {
        match self.project().sender.complete(member) {
            Ok(_) => ops::ControlFlow::Continue(()),
            Err(member) => ops::ControlFlow::Break(member.into_dispatch()),
        }
    }

    pub fn progress(
        &self,
        region: &region::Token<region::Identity<'d>>,
        mut state: Option<&mut schedule::Waits<'d>>,
    ) -> ops::ControlFlow<()> {
        self.sender.progress(region, state.as_deref_mut())?;
        self.receive.progress(region, state)
    }

    pub fn is_accepting(&self) -> bool {
        self.sender.is_accepting()
    }

    pub fn is_empty(&self) -> bool {
        self.sender.is_empty()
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
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<(), driver::result::SubmitError> {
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
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<Option<send::Transfer<'d, ID>>, driver::result::SubmitError> {
        let this = self.as_mut().project();
        let result = this.sender.send(this.binding, work, driver.context());
        if let Err(error) = result {
            self.fail(error, &mut *driver);
        }
        result
    }

    fn fail(
        self: pin::Pin<&mut Self>,
        error: driver::result::SubmitError,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        let this = self.project();
        this.sender.fail(error);
        this.receive.stop(&mut *driver);
    }

    pub fn stop(self: pin::Pin<&mut Self>, driver: &mut life::Lifecycle<'d, impl io::Report>) {
        let this = self.project();
        this.sender.stop();
        this.receive.stop(&mut *driver);
    }

    pub fn retry_stop(
        self: pin::Pin<&mut Self>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        self.project().receive.retry_stop(&mut *driver);
    }

    pub fn resume(self: pin::Pin<&mut Self>) {
        self.project().receive.resume();
    }

    pub fn retire_drop(
        self: pin::Pin<&mut Self>,
        work: maint::Work<'_, 'd>,
    ) -> Option<send::Outcome> {
        let (_, outcome, payload) = self.project().sender.retire(work)?;
        drop(payload);
        Some(outcome)
    }

    pub fn finish_sends<'turn>(
        self: pin::Pin<&'turn mut Self>,
        proof: &finish::Finish<'_, 'd, impl io::Report>,
    ) -> Drain<'turn, 'd, ID, B, M> {
        self.project().sender.finish(proof)
    }

    pub fn finish_receive(
        self: pin::Pin<&mut Self>,
        proof: &mut finish::Finish<'_, 'd, impl io::Report>,
    ) {
        self.project().receive.finish(proof);
    }
}

const _: () = assert!(
    size_of::<route::lease::Owner<'static, route::KeyTag<0>, handles::Datagram<'static>>>()
        == size_of::<(
            route::lease::Owner<'static, route::KeyTag<0>>,
            handles::Datagram<'static>
        )>()
);
