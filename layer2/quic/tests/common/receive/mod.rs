pub mod client;
pub mod copied;

use dope::core::driver::schedule::clock;
use dope_quic::{
    conn::{id, scope::Access, stream::recv::hold::Detached, wire::ingress::events},
    errors,
    runtime::mux::handler,
    stream::{RecvBuffer, release},
};
use o3::buffer::hold::evidence;
use std::{marker::PhantomData, net::SocketAddr, pin::Pin};

#[derive(Default)]
pub struct State<'d> {
    pub datagram: Option<RecvBuffer<'d>>,
    pub held_stream: Option<Detached<RecvBuffer<'d>>>,
}

#[pin_project::pin_project]
#[derive(Default)]
pub struct Events<'d, const ID: u8, C> {
    pub ready: Option<id::Handle<id::Driver<'d>, ID>>,
    connection: PhantomData<C>,
}

impl<'d, const ID: u8, C: Default> handler::Handler<'d, ID, RecvBuffer<'d>, id::Driver<'d>>
    for Events<'d, ID, C>
{
    type Connection = C;
    type Writable = handler::writable::Off;
    const ESTABLISHED: bool = true;
    const PULL_DATAGRAMS: bool = ID == 0;
    const PULL_STREAMS: bool = ID == 0;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, ID, RecvBuffer<'d>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<C, handler::Rejected> {
        Ok(C::default())
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut C,
        _: Access<'scope, 'd, ID, RecvBuffer<'d>>,
        handle: id::Handle<id::Driver<'d>, ID>,
        _: clock::Moment<'d>,
    ) {
        *self.project().ready = Some(handle);
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        panic!("retained receive packet: {error:?}");
    }
}

impl<'h, 'd, const ID: u8, C> release::Sink<id::Handle<id::Driver<'d>, ID>>
    for Pin<&'h mut Events<'d, ID, C>>
{
    type Mode = evidence::Off;
}

impl<'h, 'peer, 'd, const ID: u8, C> events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer SocketAddr>
    for Pin<&'h mut Events<'d, ID, C>>
{
    const DIAGNOSTICS: bool = true;

    fn diagnostic(&mut self, _: &'peer SocketAddr, _: usize, detail: &errors::detail::Diagnostic) {
        panic!("retained receive diagnostic: {detail:?}");
    }

    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, ID>,
        _: &'peer SocketAddr,
        error: &rustls::Error,
    ) {
        panic!("retained receive certificate: {error:?}");
    }
}
