use dope::core::driver::schedule::clock;
use dope::core::{Errno, driver::result::SubmitError, io::datagram::ReceiveError};
use dope::manifold::network::datagram::{RejectCause, send};
use dope_quic::runtime::mux::handler::{Observe, SocketEvent};
use dope_quic::runtime::mux::{Disposition, handler::Change};
use dope_test::harness::observe::VecCellExt as _;
use dope_test::quic::net::{Completion, Oracle, Outcome, Violation};
use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::rc::Rc;

use dope::runtime::shutdown;
use dope_quic::conn::{id, output::transmit, scope::Access, wire::ingress::events};
use dope_quic::errors;
use dope_quic::runtime::mux::handler::{self, writable};
use dope_quic::stream::release;
use o3::buffer::hold::evidence;
use std::{num::NonZero, pin::Pin};

use crate::common::runtime::loopback::CLIENT_ROUTE;
use crate::common::runtime::loopback::load;
use crate::common::suite;

#[derive(Default)]
pub struct Events<'d, const ID: u8> {
    pub certificates: Cell<bool>,
    pub packet: Cell<Option<(SocketAddr, usize, errors::Receive)>>,
    pub established: Cell<Vec<id::Handle<id::Driver<'d>, ID>>>,
    pub closed: Cell<Vec<id::Handle<id::Driver<'d>, ID>>>,
    pub transmit: Cell<Vec<(id::Handle<id::Driver<'d>, ID>, usize)>>,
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

pub struct Capture<'d, const ID: u8> {
    pub events: Rc<Events<'d, ID>>,
    pub stop: Rc<Cell<Option<shutdown::Trigger>>>,
    pub timed_out: Rc<Cell<bool>>,
    pub fairness: Rc<load::Fairness>,
    pub network: Observed,
}

impl<const ID: u8> Capture<'_, ID> {
    pub(super) fn finish(&self, stop: shutdown::Trigger) {
        if let Err(error) = stop.fire() {
            self.fairness.failures.push(load::Failure::Signal(error));
        }
    }

    pub(super) fn timeout(&self) {
        let Some(stop) = self.stop.take() else {
            return;
        };
        self.timed_out.set(true);
        self.finish(stop);
    }

    pub(super) fn fail(&self, error: load::Failure) {
        self.fairness.failures.push(error);
        self.is_failed();
    }

    pub(super) fn is_failed(&self) -> bool {
        let failed = self.fairness.failures.len() != 0 || self.fairness.stale.get();
        if failed && let Some(stop) = self.stop.take() {
            self.finish(stop);
        }
        failed
    }
}

impl<'d, const ID: u8> handler::Handler<'d, ID, Vec<u8>, id::Driver<'d>> for Capture<'d, ID> {
    type Connection = ();
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, ID, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, ID>,
    ) -> Result<(), handler::Rejected> {
        Ok(())
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        _: &'scope mut (),
        _: Access<'scope, 'd, ID, Vec<u8>>,
        handle: id::Handle<id::Driver<'d>, ID>,
        change: Change<clock::Moment<'d>>,
    ) -> Disposition {
        suite::established_cell(&self.events.established, handle, change)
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

    fn close(
        self: Pin<&mut Self>,
        _: handler::Close,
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

    fn observer(
        self: Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, id::Driver<'d>, ID>>> {
        if suite::is_observed::<true>(interest) {
            Some(self.into_ref().get_ref())
        } else {
            None
        }
    }
}

impl<'event, 'd, const ID: u8> Observe<SocketEvent<'event, id::Driver<'d>, ID>>
    for &Capture<'d, ID>
{
    fn observe(self, event: SocketEvent<'event, id::Driver<'d>, ID>) {
        match event {
            SocketEvent::Transmit(error) => {
                let (handle, cause) = error.into_parts();
                let mut ledger = self.network.0.borrow_mut();
                if matches!(&*ledger, Ledger::Open(_)) {
                    *ledger = Ledger::Failed(Failure::Transmit(cause));
                }
                self.events
                    .transmit
                    .push((handle, self.events.closed.len()));
            }
            SocketEvent::Receive(_, error) => {
                let mut ledger = self.network.0.borrow_mut();
                if matches!(&*ledger, Ledger::Open(_)) {
                    *ledger = Ledger::Failed(Failure::Receive(error));
                }
            }
            SocketEvent::Rejected(_, error) => {
                let mut ledger = self.network.0.borrow_mut();
                if matches!(&*ledger, Ledger::Open(_)) {
                    *ledger = Ledger::Failed(Failure::Rejected(error));
                }
            }
            SocketEvent::Accepted(_, _, _, bytes, shape) => {
                let mut ledger = self.network.0.borrow_mut();
                let Ledger::Open(oracle) = &mut *ledger else {
                    return;
                };
                let (packets, segments) = match shape {
                    handler::Shape::Plain => (NonZero::<usize>::MIN, false),
                    handler::Shape::Segmented {
                        datagrams: packets, ..
                    } => (packets, true),
                };
                if let Err(error) = oracle.accept(packets, bytes, segments) {
                    *ledger = Ledger::Failed(Failure::Contract(error));
                }
            }
            SocketEvent::Settled(_, _, _, outcome, payload, _) => {
                self.network.settle(outcome, payload);
            }
            _ => {}
        }
    }
}

impl<'d, const ID: u8> release::Sink<id::Handle<id::Driver<'d>, ID>> for Pin<&mut Capture<'d, ID>> {
    type Mode = evidence::Off;
}

impl<I, P, const ID: u8> events::Certificate<I, P> for Pin<&mut Capture<'_, ID>> {
    fn certificate(&mut self, _: I, _: P, _: &rustls::Error) {
        self.events.certificates.set(true);
    }
}
