use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::io::event::Dispatch;
use std::{
    cell::Cell, marker::PhantomData, net::SocketAddr, num::NonZero, ops::ControlFlow, pin::Pin,
};

use crate::common::manifold::datagram::Error;
use dope_core::{
    driver::{
        self,
        life::{self, finish},
        route::{self, KeyTag, Tag, kind},
        schedule, settings,
    },
    executor,
    io::{
        datagram::{self, ReceiveError},
        event::Selected,
    },
    topology::lending,
};
use dope_manifold::network::datagram::{
    Prepared, RejectCause,
    packet::Packet,
    send,
    socket::{self, Complete as _, Step},
};
use dope_test::harness::{
    observe::VecCellExt,
    peer::{self, udp},
    signals::Gate,
};

use dope_manifold::app::creation;

pub struct Collected {
    pub source: SocketAddr,
    pub bytes: Vec<u8>,
}

#[derive(Debug)]
pub enum Collect {
    Io(peer::Error),
    Source {
        expected: SocketAddr,
        actual: SocketAddr,
    },
}

type Pending<A> = (datagram::raw::Payload<Vec<u8>>, datagram::raw::Payload<Vec<u8>>, A);

pub struct State<'a, M: send::Segmented = send::Plain> {
    pub queued: Gate,
    pub received: Gate,
    pub(crate) pending: Option<Pending<M::Address>>,
    pub errors: &'a Cell<Vec<Error>>,
}

impl Collected {
    pub fn read(socket: &udp::Socket<'_>, count: NonZero<usize>) -> Result<Self, Collect> {
        let mut got = Vec::new();
        let mut buf = [0u8; 2048];
        let (received, source) = socket.recv_from(&mut buf).map_err(Collect::Io)?;
        got.extend_from_slice(&buf[..received]);
        for _ in 1..count.get() {
            let (received, current) = socket.recv_from(&mut buf).map_err(Collect::Io)?;
            if current != source {
                return Err(Collect::Source {
                    expected: source,
                    actual: current,
                });
            }
            got.extend_from_slice(&buf[..received]);
        }
        Ok(Self { source, bytes: got })
    }
}

#[pin_project::pin_project]
pub struct App<'a, 'd, M: send::Segmented> {
    #[pin]
    socket: socket::raw::State<'d, KeyTag<0>, Vec<u8>, M>,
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
            socket: prepared.bind(address, driver)?,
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

// SAFETY: the same pinned socket retains all submitted owners through finish.
unsafe impl<'d, M: send::Segmented> lending::raw::Resume<'d> for App<'_, 'd, M> where
    M::Address: Copy
{
}

// SAFETY: this root owns its one socket and reclaims it after native quiescence.
unsafe impl<'d, M: send::Segmented> executor::raw::App<'d> for App<'_, 'd, M>
where
    M::Address: Copy,
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn dispatch<'event>(
        owner: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let mut this = owner.project();
        let received = match event.select() {
            Selected::RecvData(member) => {
                member.complete::<false>(this.socket.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvEof(member) => {
                member.complete::<true>(this.socket.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvCancelled(member) => {
                member.complete::<false>(this.socket.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvExhausted(member) => {
                member.complete::<false>(this.socket.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvStarved(member) => {
                member.complete::<false>(this.socket.as_mut().receive(), &mut *driver)?
            }
            Selected::RecvFailed(member) => {
                member.complete::<false>(this.socket.as_mut().receive(), &mut *driver)?
            }
            Selected::SendOwned(member) => {
                this.socket.sender_mut().complete(member)?;
                return ControlFlow::Continue(());
            }
            other => return ControlFlow::Break(other.dispatch()),
        };
        if let Some(received) = received {
            if let Err(error) = this.state.packet(received) {
                this.state.errors.push(error);
            }
        }
        ControlFlow::Continue(())
    }

    unsafe fn park<'app, 'driver, 'turn>(
        owner: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        let mut this = owner.project();
        if !this.socket.sender().is_accepting() {
            while this
                .socket
                .as_mut()
                .sender_mut()
                .retire(turn.maint())
                .is_some()
            {}
            this.socket.as_mut().receive().retry_stop(&mut *driver);
        }
        for step in this.socket.as_mut().steps(turn.app()) {
            let result = match step {
                Step::Application => {
                    if let Err(error) = this.state.produce(this.socket.as_mut()) {
                        this.state.errors.push(error);
                    }
                    Ok(())
                }
                Step::Receive => {
                    // SAFETY: the installed root keeps this exact socket pinned through finish.
                    unsafe { this.socket.as_mut().arm(turn.app(), &mut *driver) }
                }
                Step::Send => loop {
                    // SAFETY: this socket retains accepted payloads through terminal CQ or finish.
                    match unsafe { this.socket.as_mut().send(turn.app(), &mut *driver) } {
                        Ok(Some(_)) => {}
                        Ok(None) => break Ok(()),
                        Err(error) => break Err(error),
                    }
                },
            };
            if let Err(error) = result {
                if let Err(error) = this.state.packet(Err(ReceiveError::Submit(error))) {
                    this.state.errors.push(error);
                }
                return;
            }
        }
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

    unsafe fn activate<'app, 'driver, 'turn>(
        owner: Pin<&'app mut Self>,
        target: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        if target.route() != <KeyTag<0> as Tag>::ROUTE {
            return ControlFlow::Continue(());
        }
        owner.project().socket.receive().resume();
        ControlFlow::Break(())
    }

    fn shutdown(
        owner: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        let mut this = owner.project();
        this.socket.as_mut().stop(&mut *driver);
        while this
            .socket
            .as_mut()
            .sender_mut()
            .retire(turn.maint())
            .is_some()
        {}
    }

    fn finish(
        owner: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        proof: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        let mut this = owner.project();
        let mut sends = this.socket.as_mut().sender_mut().finish(proof);
        while sends.next_drop().is_some() {}
        drop(sends);
        this.socket.receive().finish(proof);
    }
}

impl<M: send::Segmented> State<'_, M>
where
    M::Address: Copy,
{
    fn packet<'d>(
        &mut self,
        received: Result<(SocketAddr, Packet<'_, 'd>), ReceiveError>,
    ) -> Result<(), Error> {
        received.map_err(Error::Receive)?;
        self.received.hit();
        Ok(())
    }

    fn produce<'d>(
        &mut self,
        mut socket: Pin<&mut socket::raw::State<'d, KeyTag<0>, Vec<u8>, M>>,
    ) -> Result<(), Error> {
        let Some((payload, retry, address)) = self.pending.take() else {
            return Ok(());
        };
        let original = retry.as_ref().as_ptr();
        let size = retry.segment_size();
        let count = retry.packet_count();
        socket
            .as_mut()
            .sender_mut()
            .payload(payload, address)
            .map_err(|error| Error::Rejected(error.cause()))?;
        let (returned, cause) = socket
            .sender_mut()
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
