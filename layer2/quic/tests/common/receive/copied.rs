use dope::core::driver::schedule::clock;
use dope_quic::{
    conn::{id, scope::Access},
    errors,
    proto::datagram,
    runtime::{
        endpoint::{self, Endpoint, owner},
        mux::handler,
    },
    stream::{RecvBuffer, release, send::admit},
};
use o3::buffer::hold::{self, evidence};
use std::{net::SocketAddr, pin::Pin};

#[derive(Default)]
pub struct Capture<'d> {
    pub received: Option<errors::Receive>,
    pub transmitted: Option<errors::Transmit<id::Driver<'d>, 0>>,
    pub receive_error: Option<dope::core::io::datagram::ReceiveError>,
    pub rejected: Option<dope::manifold::network::datagram::RejectCause>,
    pub failed: Option<dope::manifold::network::datagram::send::Outcome>,
    pub ready: Option<id::Handle<id::Driver<'d>, 0>>,
    pub released: usize,
    pub certificates: Vec<String>,
}

impl<'d> handler::Handler<'d, 0, RecvBuffer<'d>, id::Driver<'d>> for &mut Capture<'d> {
    type Connection = ();
    type Writable = handler::writable::Off;
    const ESTABLISHED: bool = true;
    const PULL_STREAMS: bool = true;
    const SOCKET: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 0, RecvBuffer<'d>>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) -> Option<()> {
        Some(())
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, 0, RecvBuffer<'d>>,
        handle: id::Handle<id::Driver<'d>, 0>,
        _: clock::Moment<'d>,
    ) {
        self.get_mut().ready = Some(handle);
    }

    fn packet_error(self: Pin<&mut Self>, _: SocketAddr, error: errors::Receive, _: usize) {
        self.get_mut().received.get_or_insert(error);
    }

    fn transmit(self: Pin<&mut Self>, error: errors::Transmit<id::Driver<'d>, 0>) {
        self.get_mut().transmitted.get_or_insert(error);
    }

    fn receive_error(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, 0>,
        error: dope::core::io::datagram::ReceiveError,
    ) {
        self.get_mut().receive_error.get_or_insert(error);
    }

    fn rejected(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, 0>,
        error: dope::manifold::network::datagram::RejectCause,
    ) {
        self.get_mut().rejected.get_or_insert(error);
    }

    fn settled_queued(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, 0>,
        _: <id::Driver<'d> as id::Temporal>::Queued<0>,
        _: SocketAddr,
        outcome: &dope::manifold::network::datagram::send::Outcome,
        _: &[u8],
        _: clock::Moment<'d>,
    ) {
        use dope::manifold::network::datagram::send::Outcome;
        let failure = match outcome {
            Outcome::Sent(_) | Outcome::Shutdown => return,
            Outcome::Failed(error) => Outcome::Failed(*error),
            Outcome::GsoFailed(error) => Outcome::GsoFailed(*error),
            Outcome::Submit(error) => Outcome::Submit(*error),
        };
        self.get_mut().failed.get_or_insert(failure);
    }

    fn settled_flight(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, 0>,
        _: <id::Driver<'d> as id::Temporal>::Flight<0>,
        _: SocketAddr,
        outcome: &dope::manifold::network::datagram::send::Outcome,
        _: &[u8],
        _: clock::Moment<'d>,
    ) {
        use dope::manifold::network::datagram::send::Outcome;
        let failure = match outcome {
            Outcome::Sent(_) | Outcome::Shutdown => return,
            Outcome::Failed(error) => Outcome::Failed(*error),
            Outcome::GsoFailed(error) => Outcome::GsoFailed(*error),
            Outcome::Submit(error) => Outcome::Submit(*error),
        };
        self.get_mut().failed.get_or_insert(failure);
    }
}

impl<'d> release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&mut &mut Capture<'d>> {
    type Mode = evidence::On;
    fn release(
        &mut self,
        _: id::Handle<id::Driver<'d>, 0>,
        _: hold::Charge,
        _: admit::Source,
        _: release::Cause,
    ) {
        self.as_mut().get_mut().released += 1;
    }
}

impl<'d, 'peer>
    dope_quic::conn::wire::ingress::events::Sink<id::Handle<id::Driver<'d>, 0>, &'peer SocketAddr>
    for Pin<&mut &mut Capture<'d>>
{
    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, 0>,
        _: &'peer SocketAddr,
        error: &rustls::Error,
    ) {
        self.as_mut()
            .get_mut()
            .certificates
            .push(format!("{error:?}"));
    }
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct App<'events, 'd, 'pool> {
    #[pin]
    #[app(control)]
    pub server: Endpoint<'d, 0, &'events mut Capture<'d>, RecvBuffer<'d>>,
    #[pin]
    #[app(control)]
    pub client: Endpoint<
        'd,
        1,
        &'events mut crate::common::runtime::gso::Events<'d, 1>,
        Vec<u8>,
        endpoint::Idle,
        owner::Owned,
        endpoint::Native<
            'd,
            1,
            &'events mut crate::common::runtime::gso::Events<'d, 1>,
            Vec<u8>,
            datagram::Sealed<'pool>,
        >,
    >,
}
