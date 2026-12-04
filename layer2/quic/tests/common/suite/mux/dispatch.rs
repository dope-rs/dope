use crate::common::runtime::Error;
use dope::core::driver::schedule::clock;
use dope_quic::runtime::mux::handler::Delivery;
use dope_quic::runtime::mux::handler::{Observe, SocketEvent};
use dope_quic::runtime::mux::{Disposition, handler::Change};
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
use dope_quic::{
    conn::{stream::BoundEvent, wire::ingress::events},
    runtime::mux::handler::writable,
    stream::{RecvBuffer, release},
};
use dope_test::harness::observe::VecCellExt as _;
use o3::buffer::hold::evidence;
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
    pub rejected: Vec<(id::Handle<id::Driver<'d>, ID>, usize)>,
    pub datagrams: Vec<(id::Handle<id::Driver<'d>, ID>, Vec<u8>)>,
    pub streams: Vec<(id::Handle<id::Driver<'d>, ID>, Event)>,
    pub closed: Vec<id::Handle<id::Driver<'d>, ID>>,
    pub error: Option<Error>,
}

#[derive(Clone, Default)]
pub struct Capture<'d, const ID: u8 = 0> {
    pub events: Rc<RefCell<Events<'d, ID>>>,
}

impl<'d, const ID: u8> handler::Handler<'d, ID, Vec<u8>, id::Driver<'d>> for Capture<'d, ID> {
    type Connection = id::Handle<id::Driver<'d>, ID>;
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;
    const EARLY_REJECTED: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: Self::Connection,
    ) -> Result<Self::Connection, handler::Rejected> {
        Ok(handle)
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        app: &'scope mut Self::Connection,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: Self::Connection,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        match change {
            Change::Established(_) => {
                let mut events = self.events.borrow_mut();
                events.owners.push((*app, handle));
                events.established.push(handle);
            }
            Change::EarlyRejected => {
                let mut events = self.events.borrow_mut();
                let ready = events.established.len();
                events.owners.push((*app, handle));
                events.rejected.push((handle, ready));
            }
            _ => {}
        }
        Disposition::Accept
    }

    fn datagram<'scope>(
        self: Pin<&'scope mut Self>,
        app: &'scope mut Self::Connection,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: Self::Connection,
        data: Vec<u8>,
        _: clock::Moment<'d>,
    ) {
        let mut events = self.events.borrow_mut();
        events.owners.push((*app, handle));
        events.datagrams.push((handle, data));
    }

    fn stream<'scope, const READY: bool>(
        self: Pin<&'scope mut Self>,
        app: &'scope mut Self::Connection,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: Self::Connection,
        event: BoundEvent<'scope>,
        _: clock::Moment<'d>,
    ) -> mux::Disposition {
        let mut events = self.events.borrow_mut();
        events.owners.push((*app, handle));
        events.streams.push((handle, event.event()));
        mux::Disposition::Accept
    }

    fn close(
        self: Pin<&mut Self>,
        _: handler::Close<'_>,
        conn: Self::Connection,
        handle: Self::Connection,
    ) {
        let mut events = self.events.borrow_mut();
        events.owners.push((conn, handle));
        events.closed.push(handle);
    }

    fn observer(
        self: Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, id::Driver<'d>, ID>>> {
        matches!(interest, handler::Interest::Transport).then_some(self)
    }
}

impl<'event, 'd, const ID: u8> Observe<SocketEvent<'event, id::Driver<'d>, ID>>
    for Pin<&mut Capture<'d, ID>>
{
    fn observe(self, event: SocketEvent<'event, id::Driver<'d>, ID>) {
        match event {
            SocketEvent::Packet(from, error, len) => {
                self.events
                    .borrow_mut()
                    .error
                    .get_or_insert(Error::Packet { from, error, len });
            }
            _ => {}
        }
    }
}

impl<'d, const ID: u8> release::Sink<id::Handle<id::Driver<'d>, ID>> for Pin<&mut Capture<'d, ID>> {
    type Mode = evidence::Off;
}

impl<'d, I, P, const ID: u8> events::Certificate<I, P> for Pin<&mut Capture<'d, ID>> {
    fn certificate(&mut self, _: I, _: P, _: &rustls::Error) {
        self.events.borrow_mut().certificates += 1;
    }
}

#[derive(Default)]
pub struct Deferrals<'d> {
    pub established: Cell<Vec<id::Handle<id::Driver<'d>, 0>>>,
    pub certificates: Cell<bool>,
    pub attempts: Cell<Vec<(id::Handle<id::Driver<'d>, 0>, Event, Option<Key>)>>,
    pub reset_deferred: Cell<bool>,
    pub error: RefCell<Option<Error>>,
}

#[derive(Clone, Default)]
pub struct Defer<'d> {
    pub state: Rc<Deferrals<'d>>,
}

impl<'d> Defer<'d> {
    fn reply(conn: &mut Access<'_, 'd, 0, Vec<u8>>, id: Id) -> Result<(), Error> {
        let receive = conn.registry().resolve_recv(id).map_err(Error::Stream)?;
        let send = conn.registry().resolve_send(id).map_err(Error::Stream)?;
        let bytes = conn
            .receiver()
            .recv(receive, ())
            .ok_or(Error::EmptyReply)?;
        assert!(conn.registry().is_recv_eof(receive), "complete request");
        conn.sender().send(send, &bytes).map_err(Error::Stream)?;
        conn.sender().finish(send).map_err(Error::Stream)
    }
}

impl<'d> handler::Handler<'d, 0, Vec<u8>, id::Driver<'d>> for Defer<'d> {
    type Connection = ();
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) -> Result<(), handler::Rejected> {
        Ok(())
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, 0, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, 0>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        match change {
            Change::Established(_) => {
                self.state.established.push(handle);
            }
            _ => {}
        }
        Disposition::Accept
    }

    fn stream<'scope, const READY: bool>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        mut conn: Access<'scope, 'd, 0, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, 0>,
        event: BoundEvent<'scope>,
        _: clock::Moment<'d>,
    ) -> mux::Disposition {
        let key = event.key();
        let event = event.event();
        self.state.attempts.push((handle, event, key));
        if !READY {
            return mux::Disposition::Defer;
        }
        if let Event::Readable { id } = event
            && id != Id::ZERO
        {
            if let Err(error) = Self::reply(&mut conn, id) {
                self.state.error.borrow_mut().get_or_insert(error);
            }
        }
        if matches!(event, Event::Reset { .. }) && !self.state.reset_deferred.get() {
            self.state.reset_deferred.set(true);
            mux::Disposition::Defer
        } else {
            mux::Disposition::Accept
        }
    }

    fn observer(
        self: Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, id::Driver<'d>, 0>>> {
        matches!(interest, handler::Interest::Transport).then_some(self)
    }
}

impl<'event, 'd> Observe<SocketEvent<'event, id::Driver<'d>, 0>> for Pin<&mut Defer<'d>> {
    fn observe(self, event: SocketEvent<'event, id::Driver<'d>, 0>) {
        match event {
            SocketEvent::Packet(from, error, len) => {
                self.state
                    .error
                    .borrow_mut()
                    .get_or_insert(Error::Packet { from, error, len });
            }
            _ => {}
        }
    }
}

impl<'d> release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&mut Defer<'d>> {
    type Mode = evidence::Off;
}

impl<'d, I, P> events::Certificate<I, P> for Pin<&mut Defer<'d>> {
    fn certificate(&mut self, _: I, _: P, _: &rustls::Error) {
        self.state.certificates.set(true);
    }
}

#[derive(Default)]
pub struct ReplyEvents<'d> {
    pub ready: Option<id::Handle<id::Driver<'d>, 0>>,
    pub errors: Vec<errors::Receive>,
}

impl<'d> handler::Handler<'d, 0, Vec<u8>, id::Driver<'d>> for ReplyEvents<'d> {
    type Connection = ();
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) -> Result<(), handler::Rejected> {
        Ok(())
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, 0, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, 0>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        match change {
            Change::Established(_) => {
                self.get_mut().ready = Some(handle);
            }
            _ => {}
        }
        Disposition::Accept
    }

    fn observer(
        self: Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, id::Driver<'d>, 0>>> {
        matches!(interest, handler::Interest::Transport).then_some(self)
    }
}

impl<'event, 'd> Observe<SocketEvent<'event, id::Driver<'d>, 0>> for Pin<&mut ReplyEvents<'d>> {
    fn observe(self, event: SocketEvent<'event, id::Driver<'d>, 0>) {
        match event {
            SocketEvent::Packet(_, error, _) => {
                self.get_mut().errors.push(error);
            }
            _ => {}
        }
    }
}

impl<'h, 'd> release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&'h mut ReplyEvents<'d>> {
    type Mode = evidence::Off;
}

impl<'h, 'peer, 'd> events::Sink<id::Handle<id::Driver<'d>, 0>, &'peer SocketAddr>
    for Pin<&'h mut ReplyEvents<'d>>
{
}

#[derive(Default)]
pub struct Protocol<'d> {
    pub ready: Option<id::Handle<id::Driver<'d>, 0>>,
    pub received: Vec<errors::Receive>,
}

impl<'d> handler::Handler<'d, 0, RecvBuffer<'d>, id::Driver<'d>> for Protocol<'d> {
    type Connection = ();
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;
    const STREAMS: Delivery = Delivery::Pull;
    const DATAGRAMS: Delivery = Delivery::Pull;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 0, RecvBuffer<'d>>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) -> Result<(), handler::Rejected> {
        Ok(())
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, 0, RecvBuffer<'d>>,
        handle: id::Handle<id::Driver<'d>, 0>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        match change {
            Change::Established(_) => {
                self.get_mut().ready = Some(handle);
            }
            _ => {}
        }
        Disposition::Accept
    }

    fn observer(
        self: Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, id::Driver<'d>, 0>>> {
        matches!(interest, handler::Interest::Transport).then_some(self)
    }
}

impl<'event, 'd> Observe<SocketEvent<'event, id::Driver<'d>, 0>> for Pin<&mut Protocol<'d>> {
    fn observe(self, event: SocketEvent<'event, id::Driver<'d>, 0>) {
        match event {
            SocketEvent::Packet(_, error, _) => {
                self.get_mut().received.push(error);
            }
            _ => {}
        }
    }
}

impl<'h, 'd> release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&'h mut Protocol<'d>> {
    type Mode = evidence::Off;
}

impl<'h, 'peer, 'd> events::Sink<id::Handle<id::Driver<'d>, 0>, &'peer SocketAddr>
    for Pin<&'h mut Protocol<'d>>
{
}
