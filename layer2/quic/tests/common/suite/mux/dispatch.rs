use dope_quic::{
    conn::{
        id,
        scope::Access,
        stream::{Event, resident::Key},
    },
    errors,
    runtime::mux::{self, handler},
    wire::stream::Id,
};
use dope_test::harness::observe::VecCellExt as _;
use std::{
    cell::{Cell, RefCell},
    net::SocketAddr,
    pin::Pin,
    rc::Rc,
};

#[derive(Default)]
pub struct Events<'d, const ID: u8 = 0> {
    pub owners: Vec<(
        id::Handle<id::Driver<'d>, ID>,
        id::Handle<id::Driver<'d>, ID>,
    )>,
    pub certificates: usize,
    pub established: Vec<id::Handle<id::Driver<'d>, ID>>,
    pub datagrams: Vec<(id::Handle<id::Driver<'d>, ID>, Vec<u8>)>,
    pub streams: Vec<(id::Handle<id::Driver<'d>, ID>, Event)>,
    pub closed: Vec<id::Handle<id::Driver<'d>, ID>>,
}

#[derive(Clone, Default)]
pub struct Capture<'d, const ID: u8 = 0> {
    pub events: Rc<RefCell<Events<'d, ID>>>,
}

impl<'d, const ID: u8> handler::Handler<'d, ID, Vec<u8>, id::Driver<'d>> for Capture<'d, ID> {
    type Connection = id::Handle<id::Driver<'d>, ID>;
    type Writable = handler::writable::Off;
    const ESTABLISHED: bool = true;
    const DATAGRAMS: bool = true;
    const STREAMS: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: Self::Connection,
    ) -> Result<Self::Connection, handler::Rejected> {
        Ok(handle)
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        application: &'scope mut Self::Connection,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: Self::Connection,
        _: dope::core::driver::schedule::clock::Moment<'d>,
    ) {
        let mut events = self.events.borrow_mut();
        events.owners.push((*application, handle));
        events.established.push(handle);
    }

    fn datagram<'scope>(
        self: Pin<&'scope mut Self>,
        application: &'scope mut Self::Connection,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: Self::Connection,
        data: Vec<u8>,
        _: dope::core::driver::schedule::clock::Moment<'d>,
    ) {
        let mut events = self.events.borrow_mut();
        events.owners.push((*application, handle));
        events.datagrams.push((handle, data));
    }

    fn stream<'scope>(
        self: Pin<&'scope mut Self>,
        application: &'scope mut Self::Connection,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: Self::Connection,
        event: dope_quic::conn::stream::BoundEvent<'scope>,
        _: dope::core::driver::schedule::clock::Moment<'d>,
    ) -> dope_quic::runtime::mux::Disposition {
        let mut events = self.events.borrow_mut();
        events.owners.push((*application, handle));
        events.streams.push((handle, event.event()));
        mux::Disposition::Accept
    }

    fn packet_error(self: Pin<&mut Self>, from: SocketAddr, error: errors::Receive, len: usize) {
        panic!("native peer receive from {from}, {len} bytes: {error:?}");
    }

    fn close(
        self: Pin<&mut Self>,
        _: handler::Close<'_>,
        connection: Self::Connection,
        handle: Self::Connection,
    ) {
        let mut events = self.events.borrow_mut();
        events.owners.push((connection, handle));
        events.closed.push(handle);
    }
}

impl<'d, const ID: u8> dope_quic::stream::release::Sink<id::Handle<id::Driver<'d>, ID>>
    for Pin<&mut Capture<'d, ID>>
{
    type Mode = o3::buffer::hold::evidence::Off;
}

impl<'peer, 'd, const ID: u8>
    dope_quic::conn::wire::ingress::events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer SocketAddr>
    for Pin<&mut Capture<'d, ID>>
{
    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, ID>,
        _: &'peer SocketAddr,
        _: &rustls::Error,
    ) {
        self.events.borrow_mut().certificates += 1;
    }
}

#[derive(Default)]
pub struct Deferrals<'d> {
    pub established: Cell<Vec<id::Handle<id::Driver<'d>, 0>>>,
    pub certificates: Cell<bool>,
    pub attempts: Cell<Vec<(id::Handle<id::Driver<'d>, 0>, Event, Option<Key>)>>,
    pub reset_deferred: Cell<bool>,
}

#[derive(Clone, Default)]
pub struct Defer<'d> {
    pub state: Rc<Deferrals<'d>>,
}

impl<'d> handler::Handler<'d, 0, Vec<u8>, id::Driver<'d>> for Defer<'d> {
    type Connection = ();
    type Writable = handler::writable::Off;
    const ESTABLISHED: bool = true;
    const STREAMS: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) -> Result<(), handler::Rejected> {
        Ok(())
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, 0, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, 0>,
        _: dope::core::driver::schedule::clock::Moment<'d>,
    ) {
        self.state.established.push(handle);
    }

    fn stream<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        mut conn: Access<'scope, 'd, 0, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, 0>,
        event: dope_quic::conn::stream::BoundEvent<'scope>,
        _: dope::core::driver::schedule::clock::Moment<'d>,
    ) -> dope_quic::runtime::mux::Disposition {
        let key = event.key();
        let event = event.event();
        self.state.attempts.push((handle, event, key));
        if let Event::Readable { id } = event
            && id != Id::ZERO
        {
            let receive = conn.resolve_recv(id).expect("reply receive stream");
            let send = conn.resolve_send(id).expect("reply send stream");
            let bytes = conn.recv_buffer(receive).expect("reply input");
            assert!(conn.is_recv_eof(receive), "complete request");
            conn.send(send, &bytes).expect("reply admission");
            conn.finish(send).expect("reply FIN");
        }
        if matches!(event, Event::Reset { .. }) && !self.state.reset_deferred.get() {
            self.state.reset_deferred.set(true);
            mux::Disposition::Defer
        } else {
            mux::Disposition::Accept
        }
    }

    fn early_stream<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, 0, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, 0>,
        event: dope_quic::conn::stream::BoundEvent<'scope>,
        _: dope::core::driver::schedule::clock::Moment<'d>,
    ) -> dope_quic::runtime::mux::Disposition {
        self.state
            .attempts
            .push((handle, event.event(), event.key()));
        mux::Disposition::Defer
    }

    fn packet_error(self: Pin<&mut Self>, from: SocketAddr, error: errors::Receive, len: usize) {
        panic!("native deferred receive from {from}, {len} bytes: {error:?}");
    }
}

impl<'d> dope_quic::stream::release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&mut Defer<'d>> {
    type Mode = o3::buffer::hold::evidence::Off;
}

impl<'peer, 'd>
    dope_quic::conn::wire::ingress::events::Sink<id::Handle<id::Driver<'d>, 0>, &'peer SocketAddr>
    for Pin<&mut Defer<'d>>
{
    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, 0>,
        _: &'peer SocketAddr,
        _: &rustls::Error,
    ) {
        self.state.certificates.set(true);
    }
}

#[derive(Default)]
pub struct ReplyEvents<'d> {
    pub ready: Option<dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 0>>,
    pub errors: Vec<dope_quic::errors::Receive>,
}

impl<'d> dope_quic::runtime::mux::handler::Handler<'d, 0, Vec<u8>, dope_quic::conn::id::Driver<'d>>
    for ReplyEvents<'d>
{
    type Connection = ();
    type Writable = dope_quic::runtime::mux::handler::writable::Off;
    const ESTABLISHED: bool = true;

    fn create<'scope>(
        self: std::pin::Pin<&'scope mut Self>,
        _: dope_quic::conn::scope::Access<'scope, 'd, 0, Vec<u8>>,
        _: dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 0>,
    ) -> Result<(), handler::Rejected> {
        Ok(())
    }

    fn established<'scope>(
        self: std::pin::Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: dope_quic::conn::scope::Access<'scope, 'd, 0, Vec<u8>>,
        handle: dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 0>,
        _: dope::core::driver::schedule::clock::Moment<'d>,
    ) {
        self.get_mut().ready = Some(handle);
    }

    fn packet_error(
        self: std::pin::Pin<&mut Self>,
        _: SocketAddr,
        error: dope_quic::errors::Receive,
        _: usize,
    ) {
        self.get_mut().errors.push(error);
    }
}

impl<'h, 'd>
    dope_quic::stream::release::Sink<
        dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 0>,
    > for std::pin::Pin<&'h mut ReplyEvents<'d>>
{
    type Mode = o3::buffer::hold::evidence::Off;
}

impl<'h, 'peer, 'd>
    dope_quic::conn::wire::ingress::events::Sink<
        dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 0>,
        &'peer SocketAddr,
    > for std::pin::Pin<&'h mut ReplyEvents<'d>>
{
}

#[derive(Default)]
pub struct ProtocolEvents<'d> {
    pub ready: Option<dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 0>>,
    pub received: Vec<dope_quic::errors::Receive>,
}

impl<'d>
    dope_quic::runtime::mux::handler::Handler<
        'd,
        0,
        dope_quic::stream::RecvBuffer<'d>,
        dope_quic::conn::id::Driver<'d>,
    > for ProtocolEvents<'d>
{
    type Connection = ();
    type Writable = dope_quic::runtime::mux::handler::writable::Off;
    const ESTABLISHED: bool = true;
    const PULL_STREAMS: bool = true;
    const PULL_DATAGRAMS: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: dope_quic::conn::scope::Access<'scope, 'd, 0, dope_quic::stream::RecvBuffer<'d>>,
        _: dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 0>,
    ) -> Result<(), handler::Rejected> {
        Ok(())
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: dope_quic::conn::scope::Access<'scope, 'd, 0, dope_quic::stream::RecvBuffer<'d>>,
        handle: dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 0>,
        _: dope::core::driver::schedule::clock::Moment<'d>,
    ) {
        self.get_mut().ready = Some(handle);
    }

    fn packet_error(
        self: Pin<&mut Self>,
        _: SocketAddr,
        error: dope_quic::errors::Receive,
        _: usize,
    ) {
        self.get_mut().received.push(error);
    }
}

impl<'h, 'd>
    dope_quic::stream::release::Sink<
        dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 0>,
    > for Pin<&'h mut ProtocolEvents<'d>>
{
    type Mode = o3::buffer::hold::evidence::Off;
}

impl<'h, 'peer, 'd>
    dope_quic::conn::wire::ingress::events::Sink<
        dope_quic::conn::id::Handle<dope_quic::conn::id::Driver<'d>, 0>,
        &'peer SocketAddr,
    > for Pin<&'h mut ProtocolEvents<'d>>
{
}
