use crate::common::runtime::Error;
use dope_quic::runtime::mux::handler::writable;
use dope_quic::runtime::mux::handler::{Observe, SocketEvent};
use dope_quic::runtime::mux::{Disposition, handler::Change};
pub mod client;
pub mod copied;
use dope::core::{control, driver::schedule::clock};
use dope_quic::{
    conn::{id, scope::Access, stream::recv::hold::Detached, wire::ingress::events},
    errors::detail::Diagnostic,
    runtime::mux::handler,
    stream::{RecvBuffer, release},
};
use o3::buffer::hold::evidence;
use std::{marker::PhantomData, ops::ControlFlow, pin::Pin};

#[derive(Default)]
pub struct State<'d> {
    pub datagram: Option<RecvBuffer<'d>>,
    pub held_stream: Option<Detached<RecvBuffer<'d>>>,
}

pub(crate) fn take_pair<'d>(
    held: &mut Option<RecvBuffer<'d>>,
    conn: &mut Access<'_, 'd, 0, RecvBuffer<'d>>,
) -> ControlFlow<(RecvBuffer<'d>, RecvBuffer<'d>), control::Flow> {
    let Some(first) = held.take() else {
        return ControlFlow::Continue(match conn.packets().pop_datagram() {
            Some(first) => {
                *held = Some(first);
                control::Flow::More
            }
            None => control::Flow::Idle,
        });
    };
    let Some(next) = conn.packets().pop_datagram() else {
        *held = Some(first);
        return ControlFlow::Continue(control::Flow::Idle);
    };
    ControlFlow::Break((first, next))
}

#[pin_project::pin_project]
#[derive(Default)]
pub struct Events<'d, const ID: u8, C> {
    pub ready: Option<id::Handle<id::Driver<'d>, ID>>,
    pub error: Option<Error>,
    connection: PhantomData<C>,
}

impl<'d, const ID: u8, C: Default> handler::Handler<'d, ID, RecvBuffer<'d>, id::Driver<'d>>
    for Events<'d, ID, C>
{
    type Connection = C;
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;
    const DATAGRAMS: handler::Delivery = if ID == 0 {
        handler::Delivery::Pull
    } else {
        handler::Delivery::Push
    };
    const STREAMS: handler::Delivery = if ID == 0 {
        handler::Delivery::Pull
    } else {
        handler::Delivery::Push
    };

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, ID, RecvBuffer<'d>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<C, handler::Rejected> {
        Ok(C::default())
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut C,
        _: Access<'scope, 'd, ID, RecvBuffer<'d>>,
        handle: id::Handle<id::Driver<'d>, ID>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        match change {
            Change::Established(_) => {
                *self.project().ready = Some(handle);
            }
            _ => {}
        }
        Disposition::Accept
    }

    fn observer(
        self: Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, id::Driver<'d>, ID>>> {
        matches!(interest, handler::Interest::Transport).then_some(self)
    }
}

impl<'event, 'd, const ID: u8, C: Default> Observe<SocketEvent<'event, id::Driver<'d>, ID>>
    for Pin<&mut Events<'d, ID, C>>
{
    fn observe(self, event: SocketEvent<'event, id::Driver<'d>, ID>) {
        match event {
            SocketEvent::Packet(_, error, _) => {
                self.project().error.get_or_insert(Error::Receive(error));
            }
            _ => {}
        }
    }
}

impl<'h, 'd, const ID: u8, C> release::Sink<id::Handle<id::Driver<'d>, ID>>
    for Pin<&'h mut Events<'d, ID, C>>
{
    type Mode = evidence::Off;
}

impl<'h, 'd, I, P, const ID: u8, C> events::Certificate<I, P> for Pin<&'h mut Events<'d, ID, C>> {
    fn certificate(&mut self, _: I, _: P, error: &rustls::Error) {
        self.as_mut()
            .project()
            .error
            .get_or_insert_with(|| Error::Certificate(error.clone()));
    }

    fn packets(&mut self) -> Option<&mut (impl events::Packet<P> + '_)> {
        Some(self)
    }
}

impl<'h, 'd, P, const ID: u8, C> events::Packet<P> for Pin<&'h mut Events<'d, ID, C>> {
    fn packet(&mut self, _: P, _: usize, detail: &Diagnostic) {
        self.as_mut()
            .project()
            .error
            .get_or_insert_with(|| Error::Diagnostic(detail.clone()));
    }
}
