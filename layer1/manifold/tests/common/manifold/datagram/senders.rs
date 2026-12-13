use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::io::event::Dispatch;
use std::{cell::Cell, marker::PhantomData, net::SocketAddr, ops::ControlFlow, pin::Pin};

use crate::common::manifold::datagram::{Error, receive};
use dope_core::{
    driver::{
        self,
        life::{self, finish},
        route::{self, KeyTag, kind},
        schedule, settings,
    },
    executor::{self, session::Permit},
    io::datagram::{ReceiveError, payload::Payload},
    topology::lending,
};
use dope_manifold::network::datagram::{
    Prepared, RejectCause, send,
    socket::{self, Event, Step},
};
use dope_test::harness::{observe::VecCellExt, signals::Gate};
use o3::base::cell::region;

use dope_manifold::app::creation;

type Pending<A> = (Payload<Vec<u8>>, Payload<Vec<u8>>, A);

pub struct State<'a, M: send::Segmented = send::Plain> {
    pub queued: Gate,
    pub received: &'a Cell<bool>,
    pub(crate) pending: Option<Pending<M::Address>>,
    pub errors: &'a Cell<Vec<Error>>,
}

#[pin_project::pin_project]
pub struct App<'a, 'd, M: send::Segmented> {
    #[pin]
    socket: socket::State<'d, KeyTag<0>, Vec<u8>, M>,
    state: State<'a, M>,
}

impl<'a, 'd, M: send::Segmented> App<'a, 'd, M> {
    pub fn bind(
        prepared: Prepared<'d, KeyTag<0>, Vec<u8>, M>,
        address: SocketAddr,
        state: State<'a, M>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, creation::Error> {
        Ok(Self {
            socket: prepared.bind::<false>(address, driver)?,
            state,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.socket.local_addr()
    }
}

impl<'d, M: send::Segmented> executor::raw::Layout<'d> for App<'_, 'd, M> {
    type Scope = PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

impl<'d, M: send::Segmented> lending::Resume<'d> for App<'_, 'd, M> where M::Address: Copy {}

// SAFETY: this root owns its one socket and reclaims it after native quiescence.
unsafe impl<'d, M: send::Segmented> executor::raw::App<'d> for App<'_, 'd, M>
where
    M::Address: Copy,
{
    type Access = ();
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn dispatch<'event, 'i>(
        owner: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        let mut this = owner.project();
        match this.socket.as_mut().receive().dispatch(event, driver) {
            Event::Receive(Ok(_)) => this.state.received.set(true),
            Event::Receive(Err(error)) => this.state.errors.push(Error::Receive(error)),
            Event::Send(member) => {
                this.socket.sender_mut().complete(member)?;
            }
            Event::Return(flow) => return flow,
        }
        ControlFlow::Continue(())
    }

    fn parked(
        owner: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()> {
        let mut this = owner.project();
        if !this.socket.sender().is_accepting() {
            let sender = this.socket.as_mut().sender_mut();
            while sender.retire(turn.maint()).is_some() {}
            this.socket.as_mut().receive().retry_stop(&mut *driver);
        }
        for step in this.socket.as_mut().steps(turn.app()) {
            let result = match step {
                Step::Application => {
                    if let Err(error) = this.state.produce(this.socket.as_mut().sender_mut()) {
                        this.state.errors.push(error);
                    }
                    Ok(())
                }
                Step::Receive => this.socket.as_mut().arm(turn.app(), &mut *driver),
                Step::Send => loop {
                    match this.socket.as_mut().send(turn.app(), &mut *driver) {
                        Ok(Some(_)) => {}
                        Ok(None) => break Ok(()),
                        Err(error) => break Err(error),
                    }
                },
            };
            if let Err(error) = result {
                this.state
                    .errors
                    .push(Error::Receive(ReceiveError::Submit(error)));
                break;
            }
        }
        ControlFlow::Break(())
    }

    fn progress<const STOP: bool>(
        owner: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        owner.socket.progress(&view.regions().0, state)?;
        if owner.state.pending.is_some() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }

    fn observed(
        owner: Pin<&mut Self>,
        target: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'_, 'd>,
        _: &mut region::Cells<region::Identity<'d, 1>>,
    ) -> ControlFlow<()> {
        receive::activate(owner.project().socket.receive(), target)
    }

    fn shutdown<'i>(
        owner: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        let mut this = owner.project();
        this.socket.as_mut().stop(&mut *driver);
        let sender = this.socket.sender_mut();
        while sender.retire(turn.maint()).is_some() {}
    }

    fn finish(
        owner: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        proof: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        let mut this = owner.project();
        let mut sends = this.socket.as_mut().sender_mut().finish(proof.split().0);
        while sends.next_drop().is_some() {}
        this.socket.receive().finish(proof);
    }
}

impl<M: send::Segmented> State<'_, M>
where
    M::Address: Copy,
{
    fn produce(
        &mut self,
        sender: &mut socket::Sender<'_, KeyTag<0>, Vec<u8>, M>,
    ) -> Result<(), Error> {
        let Some((payload, retry, address)) = self.pending.take() else {
            return Ok(());
        };
        let original = retry.as_ref().as_ptr();
        let size = retry.segment_size();
        let count = retry.packet_count();
        sender
            .payload(payload, address)
            .map_err(|error| Error::Rejected(error.cause()))?;
        let (returned, cause) = sender
            .payload(retry, address)
            .err()
            .ok_or(Error::Accepted)?
            .into_parts();
        assert_eq!(cause, RejectCause::QueueFull);
        assert_eq!(
            returned.as_ref().as_ptr(),
            original,
            "rejection preserves its owner"
        );
        assert_eq!(returned.segment_size(), size);
        assert_eq!(returned.packet_count(), count);
        self.queued.hit();
        Ok(())
    }
}
