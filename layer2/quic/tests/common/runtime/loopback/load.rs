use dope_test::harness::observe::VecCellExt as _;
use dope_test::quic;
use o3::mem::quota;
use std::cell::{Cell, RefCell};
use std::pin::Pin;
use std::rc::Rc;

use app::step;
use dope::core::driver::{
    self,
    schedule::{app, ready},
};
use dope::runtime::shutdown;
use dope_quic::conn::{id, scope};
use dope_quic::errors::{self, SendFailure};
use dope_quic::runtime::mux::{app::Driver, auth, router::Set};

use crate::common::runtime::loopback::capture::Capture;
use crate::common::runtime::loopback::{APPLICATION_PAYLOAD, SATURATED_DATAGRAMS, SERVER_ROUTE};

#[derive(Debug)]
pub enum Failure {
    Encode(quic::EncodeError),
    Send(SendFailure<Vec<u8>>),
    Payload(quic::Violation),
    Handle,
    Selection(errors::Access),
    Ready { expected: bool, actual: bool },
    MissingReady,
    Count { actual: usize, maximum: usize },
    Signal(shutdown::FireError),
    EmptyIngress,
    IngressOverflow(usize),
    Connect(errors::Connect),
}

pub struct Fairness {
    pub target: usize,
    pub admitted: Cell<usize>,
    pub ready_stage: Cell<u8>,
    pub received: Cell<usize>,
    pub first_received_at: Cell<Option<usize>>,
    pub packets: Packets,
    pub failures: Cell<Vec<Failure>>,
    pub stale: Cell<bool>,
}

pub struct Packets {
    pub scenario: quic::Datagram,
    pub oracle: RefCell<quic::Oracle>,
}

impl Fairness {
    pub fn saturated() -> Result<Self, quic::ShapeError> {
        let scenario = Packets::scenario()?;
        Ok(Self {
            target: SATURATED_DATAGRAMS,
            admitted: Cell::new(0),
            ready_stage: Cell::new(0),
            received: Cell::new(0),
            first_received_at: Cell::new(None),
            packets: Packets {
                scenario,
                oracle: RefCell::new(quic::Oracle::new(scenario)),
            },
            failures: Cell::new(Vec::new()),
            stale: Cell::new(false),
        })
    }
}

pub struct Load {
    pub fairness: Rc<Fairness>,
    pub credit: bool,
    pub pending: Option<Vec<u8>>,
}

impl Load {
    fn send<'d>(
        &mut self,
        mut conn: scope::Access<'_, 'd, SERVER_ROUTE, Vec<u8>>,
        selected: id::Handle<id::Driver<'d>, SERVER_ROUTE>,
        handle: id::Handle<id::Driver<'d>, SERVER_ROUTE>,
        sequence: usize,
    ) -> Result<(), Failure> {
        let payload = match self.pending.take() {
            Some(payload) => payload,
            None => self
                .fairness
                .packets
                .scenario
                .try_payload(0, sequence)
                .map_err(Failure::Encode)?,
        };
        if self.fairness.ready_stage.get() == 3 {
            self.fairness.ready_stage.set(4);
        }
        if selected != handle {
            return Err(Failure::Handle);
        }
        let result = conn.try_datagram(payload).map_err(Failure::Send);
        conn.idle();
        result
    }
}

impl<'d> Driver<'d, Capture<'d, SERVER_ROUTE>, SERVER_ROUTE, Vec<u8>> for Load {
    fn accepted(&mut self) {
        self.credit = true;
    }

    fn has_work(&self, handler: Pin<&Capture<'d, SERVER_ROUTE>>) -> bool {
        self.credit
            && handler.events.established.len() != 0
            && self.fairness.admitted.get() < self.fairness.target
    }

    fn drive<'scope, 'turn, A>(
        &mut self,
        handler: Pin<&'scope mut Capture<'d, SERVER_ROUTE>>,
        conns: Set<'scope, 'd, A, (), SERVER_ROUTE, Vec<u8>>,
        parent: ready::Target<'d>,
        work: app::Work<'turn, 'd>,
        _driver: &mut driver::Local<'d>,
    ) -> quota::Admission<step::Flow>
    where
        A: auth::Mode<'d, SERVER_ROUTE, Identity = id::Driver<'d>>,
    {
        let handler = handler.as_ref();
        let ready = handler.events.established.take();
        let handle = ready.first().copied();
        handler.events.established.set(ready);
        let Some(handle) = handle else {
            return quota::Admission::Empty;
        };
        let Some(permit) = work.permit() else {
            parent.wake();
            return quota::Admission::Exhausted;
        };
        let receipt = step::Receipt::direct(permit);
        let sequence = self.fairness.admitted.get();
        if self.fairness.ready_stage.get() == 0 {
            let stale = handle
                .domain()
                .handle(handle.position(), handle.generation().wrapping_add(1));
            match conns.select_application(stale) {
                Ok(selected) => {
                    selected.run(|_, mut conn| conn.idle());
                    self.fairness.stale.set(true);
                    return quota::Admission::Item(receipt.settle(step::Flow::Yield));
                }
                Err(errors::Access::InvalidHandle) => {}
                Err(error) => {
                    self.fairness.failures.push(Failure::Selection(error));
                    return quota::Admission::Item(receipt.settle(step::Flow::Yield));
                }
            }
            self.fairness.ready_stage.set(1);
            return quota::Admission::Item(receipt.settle(step::Flow::Batch));
        }
        if self.fairness.ready_stage.get() == 1 {
            let selected = match conns.select_application(handle) {
                Ok(selected) => selected,
                Err(error) => {
                    self.fairness.failures.push(Failure::Selection(error));
                    return quota::Admission::Item(receipt.settle(step::Flow::Yield));
                }
            };
            selected.run(|_, mut conn| conn.ready());
            self.fairness.ready_stage.set(2);
            return quota::Admission::Item(receipt.settle(step::Flow::Batch));
        }
        if self.fairness.ready_stage.get() == 2 {
            if !conns.has_ready() {
                self.fairness.failures.push(Failure::Ready {
                    expected: true,
                    actual: false,
                });
                return quota::Admission::Item(receipt.settle(step::Flow::Yield));
            }
            let Some(()) = conns.next(|selected_handle, _, mut conn| {
                if selected_handle == handle {
                    conn.ready();
                } else {
                    self.fairness.failures.push(Failure::Handle);
                }
            }) else {
                self.fairness.failures.push(Failure::MissingReady);
                return quota::Admission::Item(receipt.settle(step::Flow::Yield));
            };
            self.fairness.ready_stage.set(3);
            return quota::Admission::Item(receipt.settle(step::Flow::Batch));
        }
        let result = if self.fairness.ready_stage.get() == 3 {
            if !conns.has_ready() {
                self.fairness.failures.push(Failure::Ready {
                    expected: true,
                    actual: false,
                });
                return quota::Admission::Item(receipt.settle(step::Flow::Yield));
            }
            let Some(result) = conns.next(|selected_handle, _, conn| {
                self.send(conn, selected_handle, handle, sequence)
            }) else {
                self.fairness.failures.push(Failure::MissingReady);
                return quota::Admission::Item(receipt.settle(step::Flow::Yield));
            };
            result
        } else {
            if conns.has_ready() {
                self.fairness.failures.push(Failure::Ready {
                    expected: false,
                    actual: true,
                });
                return quota::Admission::Item(receipt.settle(step::Flow::Yield));
            }
            let selected = match conns.select_application(handle) {
                Ok(selected) => selected,
                Err(error) => {
                    self.fairness.failures.push(Failure::Selection(error));
                    return quota::Admission::Item(receipt.settle(step::Flow::Yield));
                }
            };
            selected.run(|_, conn| self.send(conn, handle, handle, sequence))
        };
        match result {
            Ok(()) => {
                self.fairness.admitted.set(sequence + 1);
                let flow = if sequence + 1 < self.fairness.target {
                    step::Flow::Batch
                } else {
                    step::Flow::Yield
                };
                quota::Admission::Item(receipt.settle(flow))
            }
            Err(Failure::Send(SendFailure::Full(payload))) => {
                self.pending = Some(payload);
                self.credit = false;
                quota::Admission::Item(receipt.settle(step::Flow::Yield))
            }
            Err(error) => {
                self.fairness.failures.push(error);
                quota::Admission::Item(receipt.settle(step::Flow::Yield))
            }
        }
    }
}

impl Packets {
    pub fn scenario() -> Result<quic::Datagram, quic::ShapeError> {
        quic::Datagram::try_new(1, SATURATED_DATAGRAMS, APPLICATION_PAYLOAD)
    }
}
