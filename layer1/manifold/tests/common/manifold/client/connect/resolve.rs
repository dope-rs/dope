use dope_manifold::network::conn::egress::metadata::Queue;
use std::{cell::Cell, net::SocketAddr, rc::Rc};

use dope_core::{
    dope_sys::io::socket::addr,
    driver::{self, route::KeyTag},
    io::socket::{self, option},
};
use dope_manifold::{
    client::{
        app::{self, request},
        close::Reason,
        conn,
    },
    network::wire,
};
use dope_net::Transport;
use dope_test::harness::{
    observe::Trace,
    signals::{LocalGateRef, Progress as _},
};
use o3::buffer::storage::Shared;

use crate::common::manifold::client::{self, Case, connect};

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
    pub(crate) ready: LocalGateRef<'test>,
    pub(crate) peers: &'test Trace<Result<SocketAddr, addr::Error>, 4>,
}

impl<'d> app::Prepare<'d, (), Shared> for &Case<State<'_>> {
    fn prepare(self, out: app::Output<'_, 'd, (), Shared>) {
        let ready = self.state.ready.hits();
        let empty = out.queue.is_empty();
        if ready != 1 || !empty {
            self.audit
                .faults
                .record(connect::Error::Flush { ready, empty }.into());
        }
    }
}

impl client::Retire for Case<State<'_>> {
    type Payload = Shared;
    type Mode = request::Disabled;

    fn retired(&self, _: &Reason) {
        let ready = self.state.ready.hits();
        let peers = self.state.peers.values().map(|peers| peers.len());
        if ready != 1 || !matches!(peers, Ok(1)) {
            self.audit
                .faults
                .record(connect::Error::Disconnect { ready, peers }.into());
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for Case<State<'_>> {
    fn connect(
        &mut self,
        active: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, peer, _, _) = active.into_parts();
        self.state.peers.record(peer.into_std());
        self.state.ready.hit();
    }
}

impl client::Input for State<'_> {
    type Observation = ();

    fn quarantine(&self, _: Reason, audit: &client::Report) {
        let ready = self.ready.hits();
        if ready != 1 {
            audit
                .faults
                .record(connect::Error::Quarantine(ready).into());
        }
    }
}
