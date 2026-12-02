use dope::core::driver::schedule::clock;
use dope::core::{Errno, driver::result::SubmitError, io::datagram::ReceiveError};
use dope::manifold::network::datagram::{RejectCause, send};
use dope_quic::errors::detail;
use dope_quic::runtime::endpoint;
use dope_test::harness::observe::VecCellExt as _;
use dope_test::quic::net::{Completion, Oracle, Outcome, Violation};
use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::rc::Rc;

use dope::runtime::shutdown;
use dope_quic::conn::life::tls::clients::Authority;
use dope_quic::conn::{id, output::transmit, scope::Access};
use dope_quic::errors;
use dope_quic::proto::param;
use dope_quic::runtime::mux::handler;
use std::pin::Pin;

use crate::common::runtime::loopback::CLIENT_ROUTE;
use crate::common::runtime::loopback::load;

#[derive(Default)]
pub struct Events<'d, const ID: u8> {
    pub certificates: Cell<bool>,
    pub packet: Cell<Option<(SocketAddr, usize, errors::Receive)>>,
    pub detail: Cell<Option<(SocketAddr, usize, detail::Diagnostic)>>,
    pub established: Cell<Vec<id::Handle<id::Driver<'d>, ID>>>,
    pub closed: Cell<Vec<id::Handle<id::Driver<'d>, ID>>>,
    pub transmit: Cell<Vec<(errors::Transmit<id::Driver<'d>, ID>, usize)>>,
}

#[derive(Clone)]
pub struct Observed(Rc<RefCell<Ledger>>);

enum Ledger {
    Open(Oracle),
    Failed(Failure),
}

#[derive(Clone, Debug)]
pub enum Failure {
    Transmit(transmit::Error),
    Receive(ReceiveError),
    Rejected(RejectCause),
    Contract(Violation),
    Send {
        bytes: usize,
        error: Errno,
        contract: Option<Violation>,
    },
    Submit {
        bytes: usize,
        error: SubmitError,
        contract: Option<Violation>,
    },
    Shutdown {
        bytes: usize,
        contract: Option<Violation>,
    },
}

impl Default for Observed {
    fn default() -> Self {
        Self(Rc::new(RefCell::new(Ledger::Open(Oracle::default()))))
    }
}

impl Observed {
    pub(super) fn is_complete(&self) -> bool {
        matches!(&*self.0.borrow(), Ledger::Open(oracle) if oracle.is_complete())
    }

    fn settle(&self, outcome: &send::Outcome, payload: &[u8]) {
        let mut ledger = self.0.borrow_mut();
        let Ledger::Open(oracle) = &mut *ledger else {
            return;
        };
        let bytes = payload.len();
        match outcome {
            send::Outcome::Sent(sent) => {
                if let Err(error) = oracle.settle(bytes, Outcome::Sent(sent.into_raw())) {
                    *ledger = Ledger::Failed(Failure::Contract(error));
                }
            }
            send::Outcome::Failed(error) | send::Outcome::GsoFailed(error) => {
                let contract = oracle.settle(bytes, Outcome::Failed).err();
                *ledger = Ledger::Failed(Failure::Send {
                    bytes,
                    error: *error,
                    contract,
                });
            }
            send::Outcome::Shutdown => {
                let contract = oracle.settle(bytes, Outcome::Shutdown).err();
                *ledger = Ledger::Failed(Failure::Shutdown { bytes, contract });
            }
            send::Outcome::Submit(error) => {
                let contract = oracle.settle(bytes, Outcome::Failed).err();
                *ledger = Ledger::Failed(Failure::Submit {
                    bytes,
                    error: *error,
                    contract,
                });
            }
        }
    }

    pub fn finish(&self) -> Result<Completion, Failure> {
        match &*self.0.borrow() {
            Ledger::Open(oracle) => oracle.finish().map_err(Failure::Contract),
            Ledger::Failed(error) => Err(error.clone()),
        }
    }
}

pub struct Connect<P = param::Set> {
    pub peer: SocketAddr,
    pub authority: Authority,
    pub params: P,
}

pub struct Capture<'d, const ID: u8> {
    pub events: Rc<Events<'d, ID>>,
    pub stop: Rc<Cell<Option<shutdown::Trigger>>>,
    pub connect: Option<Connect>,
    pub timed_out: Rc<Cell<bool>>,
    pub fairness: Rc<load::Fairness>,
    pub gso_active: Rc<Cell<Option<bool>>>,
    pub network: Network,
}

pub struct Network {
    pub observed: Observed,
    pub ingress: Rc<Cell<usize>>,
}

impl<const ID: u8> Capture<'_, ID> {
    pub(super) fn finish(&self, stop: shutdown::Trigger) {
        if let Err(error) = stop.fire() {
            self.fairness.failures.push(load::Failure::Signal(error));
        }
    }
}

impl<'d, const ID: u8> handler::Handler<'d, ID, Vec<u8>, id::Driver<'d>> for Capture<'d, ID> {
    type Connection = ();
    type Writable = handler::writable::Off;
    const ESTABLISHED: bool = true;
    const DATAGRAMS: bool = true;
    const SOCKET: bool = true;
    const INGRESS: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Option<()> {
        Some(())
    }

    fn established<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, ID>,
        _: clock::Moment<'d>,
    ) {
        self.events.established.push(handle);
    }

    fn datagram<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
        data: Vec<u8>,
        _: clock::Moment<'d>,
    ) {
        let this = self.get_mut();
        if ID == CLIENT_ROUTE {
            if let Err(error) = this.fairness.packets.oracle.borrow_mut().observe(&data) {
                this.fairness.failures.push(load::Failure::Payload(error));
            }
            let count = this.fairness.packets.oracle.borrow().delivered();
            this.fairness.received.set(count);
            if this.fairness.first_received_at.get().is_none() {
                this.fairness
                    .first_received_at
                    .set(Some(this.fairness.admitted.get()));
            }
            if count > this.fairness.target {
                this.fairness.failures.push(load::Failure::Count {
                    actual: count,
                    maximum: this.fairness.target,
                });
            }
        }
    }

    fn transmit(self: Pin<&mut Self>, error: errors::Transmit<id::Driver<'d>, ID>) {
        let this = self.get_mut();
        let mut ledger = this.network.observed.0.borrow_mut();
        if matches!(&*ledger, Ledger::Open(_)) {
            *ledger = Ledger::Failed(Failure::Transmit(error.cause().clone()));
        }
        this.events.transmit.push((error, this.events.closed.len()));
    }

    fn receive_error(self: Pin<&mut Self>, _: id::Domain<id::Driver<'d>, ID>, error: ReceiveError) {
        let mut ledger = self.network.observed.0.borrow_mut();
        if matches!(&*ledger, Ledger::Open(_)) {
            *ledger = Ledger::Failed(Failure::Receive(error));
        }
    }

    fn rejected(self: Pin<&mut Self>, _: id::Domain<id::Driver<'d>, ID>, error: RejectCause) {
        let mut ledger = self.network.observed.0.borrow_mut();
        if matches!(&*ledger, Ledger::Open(_)) {
            *ledger = Ledger::Failed(Failure::Rejected(error));
        }
    }

    fn accepted(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, ID>,
        _: <id::Driver<'d> as id::Temporal>::Queued<ID>,
        _: SocketAddr,
        bytes: usize,
        shape: handler::Shape,
    ) {
        let mut ledger = self.network.observed.0.borrow_mut();
        let Ledger::Open(oracle) = &mut *ledger else {
            return;
        };
        let (datagrams, segmented) = match shape {
            handler::Shape::Plain => (std::num::NonZero::<usize>::MIN, false),
            handler::Shape::Segmented { datagrams, .. } => (datagrams, true),
        };
        if let Err(error) = oracle.accept(datagrams, bytes, segmented) {
            *ledger = Ledger::Failed(Failure::Contract(error));
        }
    }

    fn settled_queued(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, ID>,
        _: <id::Driver<'d> as id::Temporal>::Queued<ID>,
        _: SocketAddr,
        outcome: &send::Outcome,
        payload: &[u8],
        _: clock::Moment<'d>,
    ) {
        self.network.observed.settle(outcome, payload);
    }

    fn settled_flight(
        self: Pin<&mut Self>,
        _: id::Domain<id::Driver<'d>, ID>,
        _: <id::Driver<'d> as id::Temporal>::Flight<ID>,
        _: SocketAddr,
        outcome: &send::Outcome,
        payload: &[u8],
        _: clock::Moment<'d>,
    ) {
        self.network.observed.settle(outcome, payload);
    }

    fn ingress<'driver>(
        self: Pin<&mut Self>,
        _: SocketAddr,
        bytes: usize,
        _: clock::Moment<'driver>,
    ) {
        let this = self.get_mut();
        if bytes == 0 {
            this.fairness.failures.push(load::Failure::EmptyIngress);
        }
        let count = match this.network.ingress.get().checked_add(1) {
            Some(count) => count,
            None => {
                this.fairness
                    .failures
                    .push(load::Failure::IngressOverflow(this.network.ingress.get()));
                return;
            }
        };
        this.network.ingress.set(count);
    }

    fn close(
        self: Pin<&mut Self>,
        _: handler::Close<'_>,
        _: (),
        handle: id::Handle<id::Driver<'d>, ID>,
    ) {
        let this = self.get_mut();
        this.events.closed.push(handle);
        if this.events.transmit.len() != 0
            && let Some(stop) = this.stop.take()
        {
            this.finish(stop);
        }
    }

    fn packet_error(self: Pin<&mut Self>, from: SocketAddr, error: errors::Receive, len: usize) {
        self.events.packet.set(Some((from, len, error)));
    }
}

pub struct Control<'step, 'd, const ID: u8>(&'step mut Capture<'d, ID>);

impl<'step, 'd, const ID: u8> Control<'step, 'd, ID> {
    pub fn new(capture: &'step mut Capture<'d, ID>) -> Self {
        Self(capture)
    }

    pub fn timeout(&mut self) {
        let Some(stop) = self.0.stop.take() else {
            return;
        };
        self.0.timed_out.set(true);
        self.0.finish(stop);
    }

    pub fn fail(&mut self, error: load::Failure) {
        self.0.fairness.failures.push(error);
        self.is_failed();
    }

    pub fn is_failed(&mut self) -> bool {
        let failed = self.0.fairness.failures.len() != 0 || self.0.fairness.stale.get();
        if failed && let Some(stop) = self.0.stop.take() {
            self.0.finish(stop);
        }
        failed
    }

    pub fn take_connect(&mut self) -> Option<Connect> {
        self.0.connect.take()
    }

    pub fn gso_active(&self) -> Option<bool> {
        self.0.gso_active.get()
    }

    pub fn set_gso(&mut self, active: bool) {
        self.0.gso_active.set(Some(active));
    }
}

impl<'d, const ID: u8> dope_quic::stream::release::Sink<id::Handle<id::Driver<'d>, ID>>
    for Pin<&mut Capture<'d, ID>>
{
    type Mode = o3::buffer::hold::evidence::Off;
}

impl<'d, 'peer, const ID: u8>
    dope_quic::conn::wire::ingress::events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer SocketAddr>
    for Pin<&mut Capture<'d, ID>>
{
    fn certificate(
        &mut self,
        _: id::Handle<id::Driver<'d>, ID>,
        _: &'peer SocketAddr,
        _: &rustls::Error,
    ) {
        self.events.certificates.set(true);
    }

    fn diagnostic(&mut self, from: &'peer SocketAddr, len: usize, detail: &detail::Diagnostic) {
        self.events.detail.set(Some((*from, len, detail.clone())));
    }
}

// SAFETY: the control moves only test-owned command/timer state and cannot
// replace the handler installed beneath the endpoint.
unsafe impl<'d, const ID: u8> endpoint::raw::Control<'d, ID> for Capture<'d, ID> {
    type View<'step>
        = Control<'step, 'd, ID>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(handler: std::pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        Control::new(handler.get_mut())
    }
}
