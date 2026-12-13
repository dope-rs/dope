use dope_core::driver::retained::flight;
use dope_core::{
    dope_sys::io::reactor::event::{Report, kind},
    io::event::net::Owned,
};
use std::{marker::PhantomData, net::SocketAddr, ops, pin};

use dope_core::{
    driver::{
        life, result,
        route::{self, Identity, lease},
        schedule::{self, app, ready},
    },
    io::{event, fd::handles},
};
use o3::{
    base::cell::region,
    buffer::{self, pool},
    mem::slot,
};
use send::flights;

use crate::network::datagram::{
    Delivery, Tag, packet, send,
    socket::{Receive, Sender, Step},
};

#[pin_project::pin_project(!Unpin)]
pub struct State<
    'd,
    ID: Identity,
    B: buffer::raw::Source = pool::Cursor,
    M: send::Mode = send::Plain,
> {
    #[pin]
    pub(in crate::network::datagram) receive: Receive<'d, ID>,
    pub(in crate::network::datagram) retention: packet::Retainer<'d, ID::Path>,
    pub(in crate::network::datagram) recv_flights: flight::raw::Slots<'d, Tag<ID, kind::Recv>>,
    pub(in crate::network::datagram) sender: Sender<'d, ID, B, M>,
    pub(in crate::network::datagram) binding: handles::Datagram<'d>,
    pub(in crate::network::datagram) bound_addr: SocketAddr,
    pub(in crate::network::datagram) priority: Step,
}

impl<'d, ID: Identity, B: buffer::raw::Source, M: send::Mode> State<'d, ID, B, M> {
    pub fn retainer(&self) -> packet::Retainer<'d, ID::Path> {
        self.retention
    }

    pub fn wake_target(self: pin::Pin<&Self>) -> ready::Target<'d> {
        use dope_core::io::socket::raw::Endpoint as _;

        self.get_ref().binding.receiver().target()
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
        let sender = self.sender_mut();
        let entry = match sender.flights.complete(done) {
            Ok(Some(entry)) => entry,
            Ok(None) => return ops::ControlFlow::Continue(None),
            Err(done) => return ops::ControlFlow::Break(done.dispatch()),
        };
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

    pub fn arm(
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

    pub fn send(
        mut self: pin::Pin<&mut Self>,
        work: app::Work<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Option<send::Transfer<'d, ID>>, result::SubmitError>
    where
        M: send::Mode<Selector = ()>,
    {
        let this = self.as_mut().project();
        let result = this.sender.send(this.binding, work, driver.context());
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
    size_of::<handles::Datagram<'static>>()
        == size_of::<(
            lease::Claim<'static, route::KeyTag<0>>,
            handles::Datagram<'static>
        )>()
);
