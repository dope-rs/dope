use dope_core::driver::receive::Target;
use dope_manifold::network::conn::pool::send::{Complete, Output};
use dope_manifold::network::listener::{conn, handler::events};
use {
    crate::common::Buffer,
    dope_core::{
        dope_sys::io::socket::addr,
        driver::{route::Identity, schedule::ready::node::owner},
    },
    dope_manifold::{
        app::receive::Failure,
        network::wire::{
            self, failure, open,
            receive::{self, eof, mode, publish},
            send::{self, progress},
            terminal,
        },
    },
    dope_test::harness::{observe::VecCellExt as _, signals::Gate},
    o3::buffer::write::{Sink as _, consume::scope},
    std::{cell::Cell, option, rc::Rc, task::Poll},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    Protocol,
    Truncated,
    Closing,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    Empty,
    Finish(scope::Error),
    Peer(addr::Error),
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
    Application(Failure),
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
    pub(crate) close: Gate,
    pub(crate) retired: Gate,
    pub(crate) events: Cell<Vec<Event>>,
    pub(crate) writes: Cell<usize>,
}

impl Probe {
    pub fn new(mode: Mode) -> Rc<Self> {
        Rc::new(Self {
            mode,
            eof: Cell::new(0),
            chunk: Gate::new(),
            close: Gate::new(),
            retired: Gate::new(),
            events: Cell::default(),
            writes: Cell::new(0),
        })
    }

    fn write(&self, store: &mut Buffer<64>, bytes: &[u8]) {
        assert_eq!(store.bytes.write_slice(bytes), Ok(()));
        self.writes.set(self.writes.get() + 1);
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

    pub(crate) fn end<ID: Identity>(&self, end: events::End<'_, '_, ID>) {
        match end {
            events::End::Closing { .. } => {
                self.observe(Event::Close);
                self.close.hit();
            }
            events::End::Retired(conn) => {
                if let Some(conn::Failure::Application(cause)) = conn.failure() {
                    self.observe(Event::Application(*cause));
                }
                self.observe(Event::Retired);
                self.retired.hit();
            }
        }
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
    fn prepare(&mut self, store: &mut Buffer<64>) -> Control {
        if !self.terminal_control {
            return Control::None;
        }
        let control = self.probe.mode.control();
        if control != Control::Stall {
            self.probe.write(store, b"!");
            self.terminal_control = false;
            self.terminal_inflight = true;
            self.probe.observe(Event::ControlPrepared);
        }
        control
    }

    fn sent(&mut self, store: &Buffer<64>) {
        if self.terminal_inflight && store.bytes.is_empty() {
            self.terminal_inflight = false;
            self.probe.observe(Event::ControlSent);
        }
    }

    fn receive<'w, 'd: 'w>(
        &mut self,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Self>, impl Target<'d>>,
    ) where
        Self: 'w,
    {
        match self.probe.mode {
            Mode::EofOnData { control } => {
                self.terminal_control = control;
                end.eof();
            }
            Mode::CleanOnData => {
                end.terminal(terminal::Terminal::Clean);
            }
            Mode::FailOnData { .. } | Mode::StallOnData => {
                self.terminal_control = true;
                end.terminal(terminal::Terminal::Failed(terminal::Error::from_cause(
                    Fault::Protocol,
                )));
            }
            Mode::FailOnEof | Mode::CleanOnEof { .. } => {}
        }
    }
}

pub struct Ingress;

impl receive::Policy<Wire> for Ingress {
    type Batch<'a> = option::IntoIter<&'a [u8]>;
    type Cursor<'w, 'd>
        = crate::common::Shared<'d>
    where
        'd: 'w;
    type Native<'w, 'd>
        = receive::Chunk<'w, 'd, Wire, crate::common::Open, mode::Disabled>
    where
        'd: 'w;
    type Eof = eof::State;
    type Reserve = ();
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = publish::Raw;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut Wire,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire>, impl Target<'d>>,
    ) -> Self::Batch<'input>
    where
        'd: 'w,
        'w: 'a + 'input,
    {
        wire.receive(end);
        Some(&*bytes).into_iter()
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut Wire,
        bytes: crate::common::Received<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, Wire>, impl Target<'d>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        'd: 'w,
        'w: 'a,
    {
        let bytes = bytes.into();
        wire.receive(end);
        Some(bytes)
    }
}

impl eof::Eof<Wire> for Ingress {
    fn eof<'w, 'd: 'w, ID: Identity + 'w>(
        wire: &mut Wire,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Wire>, impl Target<'d>>,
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

    fn encode<'input, 'w, ID: Identity + 'w, I: send::Source<'input>>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        input: &mut progress::Input<'input, I>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        let limit = store.bytes.available();
        for part in input.take(limit) {
            wire.probe.write(store, part.bytes());
        }
        Poll::Ready(Ok(()))
    }

    fn after_send<'a, 'turn, 'w, 'd, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        mut done: Complete<'a, Self::SendStorage<'w>>,
        _: terminal::Send<'turn, 'd, terminal::Error<'w, Self>, impl Target<'d>>,
    ) -> (
        Option<terminal::Failed<'turn>>,
        send::Availability,
        Option<Output<'a, Self::SendStorage<'w>>>,
    )
    where
        Self: 'w,
    {
        wire.sent(done.get_mut());
        (None, send::Availability::Unchanged, done.output())
    }

    fn settle_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        end: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> (Poll<()>, send::Availability)
    where
        Self: 'w,
    {
        if end.is_some() {
            assert!(wire.probe.mode.control() != Control::Fail);
        }
        wire.sent(store);
        (Poll::Ready(()), send::Availability::Unchanged)
    }

    fn flush_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        wire.prepare(store);
        Poll::Ready(Ok(()))
    }

    fn drain_send<'w, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        end: Option<terminal::Drain<'_, 'w, Self>>,
    ) -> Poll<()>
    where
        Self: 'w,
    {
        if wire.prepare(store) == Control::Fail {
            match end {
                Some(end) => end.fail(Fault::Closing),
                None => wire.probe.observe(Event::MissingAdmission),
            }
        }
        Poll::Ready(())
    }
}
