use std::{cell::Cell, rc::Rc};

use dope_core::{
    driver::{route::Identity, schedule::ready::task::owner},
    io::{recv, socket},
};
use dope_manifold::network::wire;
use dope_manifold::network::wire::receive::{eof, mode, reserve};
use dope_manifold::network::wire::send::reclaim;
use dope_manifold::network::wire::{failure, open, receive, send, terminal};
use dope_test::harness::{observe::VecCellExt as _, signals::Gate};
use o3::buffer::write::{Sink as _, consume};

use crate::common::Buffer;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    Protocol,
    Truncated,
    Closing,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Peer(socket::Error),
    Chunk(Vec<u8>),
    Deferred(Vec<u8>),
    Generation(owner::Lane, owner::Generation),
    Owned(Option<usize>),
    ControlPrepared,
    ControlSent,
    ShutdownRequested,
    PeerEof,
    MissingAdmission,
    Wire(Fault, Option<Fault>, usize),
    Application(dope_manifold::app::receive::Failure),
    Eof,
    Timeout,
    Close,
    Retired,
}

#[derive(Clone, Copy)]
pub enum Mode {
    FailOnEof,
    FailOnData { closing: bool },
    StallOnData,
    CleanOnData,
    CleanOnEof { control: bool },
    EofOnData { control: bool },
}

impl Mode {
    fn control(self) -> Control {
        match self {
            Self::FailOnData { closing: true } => Control::Fail,
            Self::FailOnData { closing: false }
            | Self::CleanOnEof { control: true }
            | Self::EofOnData { control: true } => Control::Send,
            Self::StallOnData => Control::Stall,
            _ => Control::None,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Control {
    None,
    Send,
    Stall,
    Fail,
}

pub struct Probe {
    mode: Mode,
    pub(crate) eof: Cell<usize>,
    pub(crate) chunk: Gate,
    pub(crate) events: Rc<Cell<Vec<Event>>>,
    pub(crate) writes: Cell<Vec<Result<(), consume::Error>>>,
    pub(crate) admissions: Cell<Vec<Control>>,
}

impl Probe {
    pub fn new(events: Rc<Cell<Vec<Event>>>, mode: Mode) -> Self {
        Self {
            mode,
            eof: Cell::new(0),
            chunk: Gate::new(),
            events,
            writes: Cell::new(Vec::new()),
            admissions: Cell::new(Vec::new()),
        }
    }

    pub fn check(&self) {
        let writes = self.writes.take();
        assert!(
            writes.iter().all(Result::is_ok),
            "wire buffer writes: {:?}",
            writes
        );
        assert!(
            !self.admissions.take().contains(&Control::Fail),
            "a failed closing operation cannot obtain another admission"
        );
    }

    pub(crate) fn observe_eof(&self) {
        self.eof.set(self.eof.get() + 1);
    }

    pub fn eof_count(&self) -> usize {
        self.eof.get()
    }

    pub(crate) fn observe(&self, event: Event) {
        self.events.push(event);
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for Rc<Probe> {
    fn try_open(&mut self) -> Result<Option<(Wire, Buffer<64>)>, open::Error<'w, Wire>> {
        let wire = Wire {
            terminal_control: false,
            terminal_inflight: false,
            probe: Rc::clone(self),
        };
        Ok(Some((wire, Buffer::default())))
    }
}

pub struct Wire {
    pub(crate) terminal_control: bool,
    pub(crate) terminal_inflight: bool,
    pub(crate) probe: Rc<Probe>,
}

impl Wire {
    pub(crate) fn receive<'w, 'd: 'w, T>(
        &mut self,
        output: T,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Self>>,
    ) -> T
    where
        Self: 'w,
    {
        match self.probe.mode {
            Mode::EofOnData { control } => {
                self.terminal_control = control;
                {
                    let output = output;
                    end.eof();
                    output
                }
            }
            Mode::CleanOnData => {
                let output = output;
                end.terminal(terminal::Terminal::Clean);
                output
            }
            Mode::FailOnData { .. } | Mode::StallOnData => {
                self.terminal_control = true;
                {
                    let output = output;
                    end.terminal(terminal::Terminal::Failed(terminal::Error::from_cause(
                        Fault::Protocol,
                    )));
                    output
                }
            }
            Mode::FailOnEof | Mode::CleanOnEof { .. } => {
                drop(end);
                output
            }
        }
    }
}

pub struct Ingress;

impl receive::Policy<Wire> for Ingress {
    type Batch<'a> = std::option::IntoIter<&'a [u8]>;
    type Cursor<'w, 'd>
        = recv::Shared<'d>
    where
        'd: 'w;
    type Native<'w, 'd>
        = receive::Chunk<'w, 'd, Wire, mode::Disabled>
    where
        'd: 'w;
    type Eof = eof::State;
    type Reserve = reserve::Borrowed;
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = receive::publication::Raw;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: <Self::Reserve as reserve::Kind<Wire>>::Transaction<'a, 'w, 'd, ID>,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> Self::Batch<'input>
    where
        'd: 'w,
        'w: 'a + 'input,
    {
        let wire = txn.into_wire();
        wire.receive(Some(&*bytes).into_iter(), end)
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: <Self::Reserve as reserve::Kind<Wire>>::Transaction<'a, 'w, 'd, ID>,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        'd: 'w,
        'w: 'a,
    {
        let wire = txn.into_wire();
        wire.receive(Some(bytes.into_shared()), end)
            .map(receive::Chunk::from_raw)
    }
}

impl eof::Eof<Wire> for Ingress {
    fn eof<'w, 'd: 'w, ID: Identity + 'w>(
        wire: &mut Wire,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Wire>>,
    ) {
        wire.probe.observe_eof();
        wire.terminal_control = wire.probe.mode.control() != Control::None;
        match wire.probe.mode {
            Mode::FailOnEof => end.terminal(terminal::Terminal::Failed(
                terminal::Error::from_cause(Fault::Truncated),
            )),
            _ => end.terminal(terminal::Terminal::Clean),
        }
    }
}

impl failure::Errors<failure::Terminal> for Wire {
    type Error<'d>
        = Fault
    where
        Self: 'd;
}

impl wire::Spec for Wire {
    type Connection<'d, ID: Identity + 'd>
        = Self
    where
        Self: 'd;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd>
        = Rc<Probe>
    where
        Self: 'd;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Rc<Probe>
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d>
        = Buffer<64>
    where
        Self: 'd;
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Possible;

    type Bootstrap = Self;
    type Receive = Ingress;
    type Reclaim = reclaim::OnSubmit;

    fn encode<'input, 'w, ID: Identity + 'w, I: send::Source<'input>>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        input: &mut send::progress::Input<'input, I>,
    ) -> std::task::Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        let limit = store.bytes.available();
        if !I::VECTORED && (limit == 0 || input.is_empty()) {
            wire.probe.writes.push(store.bytes.write_slice(&[]));
        }
        for part in input.take(limit) {
            wire.probe
                .writes
                .push(store.bytes.write_slice(part.bytes()));
        }
        std::task::Poll::Ready(Ok(()))
    }

    fn after_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        sent: dope_core::io::transfer::Len,
    ) -> (Result<(), terminal::Error<'w, Self>>, send::Availability)
    where
        Self: 'w,
    {
        send::Consume::consume_max(store, sent);
        if wire.terminal_inflight && store.bytes.is_empty() {
            wire.terminal_inflight = false;
            wire.probe.observe(Event::ControlSent);
        }
        (Ok(()), send::Availability::Unchanged)
    }

    fn settle_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        sent: dope_core::io::transfer::Len,
        end: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> (std::task::Poll<()>, send::Availability)
    where
        Self: 'w,
    {
        if end.is_some() {
            wire.probe.admissions.push(wire.probe.mode.control());
        }
        send::Consume::consume_max(store, sent);
        if wire.terminal_inflight && store.bytes.is_empty() {
            wire.terminal_inflight = false;
            wire.probe.observe(Event::ControlSent);
        }
        (std::task::Poll::Ready(()), send::Availability::Unchanged)
    }

    fn flush_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
    ) -> std::task::Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        if wire.terminal_control && wire.probe.mode.control() != Control::Stall {
            wire.probe.writes.push(store.bytes.write_slice(b"!"));
            wire.terminal_control = false;
            wire.terminal_inflight = true;
            wire.probe.observe(Event::ControlPrepared);
        }
        std::task::Poll::Ready(Ok(()))
    }

    fn drain_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        end: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> std::task::Poll<()>
    where
        Self: 'w,
    {
        if wire.terminal_control && wire.probe.mode.control() != Control::Stall {
            wire.probe.writes.push(store.bytes.write_slice(b"!"));
            wire.terminal_control = false;
            wire.terminal_inflight = true;
            wire.probe.observe(Event::ControlPrepared);
            if wire.probe.mode.control() == Control::Fail {
                match end {
                    Some(end) => end.fail(Fault::Closing),
                    None => wire.probe.observe(Event::MissingAdmission),
                }
            }
        }
        std::task::Poll::Ready(())
    }
}
