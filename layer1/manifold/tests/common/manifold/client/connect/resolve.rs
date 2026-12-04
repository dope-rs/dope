use dope_manifold::client::app::SendEvents;
use dope_manifold::network::conn::egress::metadata::Queue;
use std::{cell::Cell, convert::Infallible, net::SocketAddr, rc::Rc};

use dope_core::{
    driver::{self, route::KeyTag, schedule::ready},
    io::socket::{self, option},
};
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt,
        close::{self, Reason},
        conn::{self, open},
        session::{self, response::work},
    },
    network::wire,
};
use dope_net::Transport;
use dope_test::harness::{
    observe::Trace,
    signals::{LocalGateRef, Progress as _},
};
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared},
    mem::slot,
};

use crate::common::{
    contract::codec,
    manifold::client::{self, Report, connect},
};

pub struct Addr {
    pub(crate) socket: SocketAddr,
    pub(crate) resolves: Rc<Cell<usize>>,
}

pub struct Net;

impl From<&Addr> for socket::Inet {
    fn from(addr: &Addr) -> Self {
        addr.resolves.set(addr.resolves.get() + 1);
        Self::from(&addr.socket)
    }
}

impl Transport for Net {
    type Addr = Addr;
    type Prepared = socket::Inet;
    type StreamConfig = ();

    fn options(_: Self::StreamConfig) -> option::Set {
        option::Set::default()
    }
}

pub struct State<'test> {
    pub(crate) audit: Rc<Report>,
    pub(crate) codec: codec::Pending,
    pub(crate) ready: LocalGateRef<'test>,
    pub(crate) peers: &'test Trace<socket::Addr, 4>,
}

impl<'d> app::Prepare<'d, (), Shared> for &mut State<'_> {
    fn prepare(self, out: app::Output<'_, 'd, (), Shared>) {
        let ready = self.ready.hits();
        let empty = out.queue.is_empty();
        if ready != 1 || !empty {
            self.audit
                .faults
                .record(connect::Error::Flush { ready, empty }.into());
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Application<'w, 'd, W> for State<'_> {
    type ConnState = ();
    type Continuation = resume::Retained;
    type Connect = Full;
    type Failure = Observed;
    type Send = Shared;
    type Requests = request::Disabled;

    fn output(&mut self) -> Option<impl app::Prepare<'d, Self::ConnState, Self::Send>> {
        Some(self)
    }

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send>> {
        Some(self.audit.send_counts::<true>())
    }

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Receive(error));
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        _: &Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        let ready = self.ready.hits();
        let peers = self.peers.values().map(|peers| peers.len());
        if ready != 1 || !matches!(peers, Ok(1)) {
            self.audit
                .faults
                .record(connect::Error::Disconnect { ready, peers }.into());
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for State<'_> {
    fn connect(
        &mut self,
        active: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, peer, _, _) = active.into_parts();
        self.peers.record(peer.into());
        self.ready.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Failed<'w, 'd, W> for State<'_> {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Connect(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Exhausted<'w, 'd, W> for State<'_> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(client::Error::Exhaust(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> session::Parser<'w, 'd, W> for State<'_> {
    fn quarantine(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let ready = self.ready.hits();
        if ready != 1 {
            self.audit
                .faults
                .record(connect::Error::Quarantine(ready).into());
        }
    }

    type Observation = ();
    type Codec = codec::Pending;
    type Pending = Infallible;

    fn codec(&self) -> &Self::Codec {
        &self.codec
    }

    fn decode<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        _: &conn::Closing,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        codec::Pending::try_decode(input, work)
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        Ok(self.codec.poll_eof(input, work, close).is_ready())
    }
}
