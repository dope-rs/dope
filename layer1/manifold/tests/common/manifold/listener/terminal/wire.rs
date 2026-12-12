use dope_core::driver::receive::Target;
use {
    crate::common::Buffer,
    dope_core::{
        dope_sys::io::socket::addr,
        driver::{route::Identity, schedule::ready::task::owner},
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
    o3::buffer::write::{Sink as _, consume},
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
        Some(receive::Chunk::from_raw(bytes))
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
            wire.probe
                .writes
                .push(store.bytes.write_slice(part.bytes()));
        }
        Poll::Ready(Ok(()))
    }

    fn after_send<'a, 'turn, 'w, 'd, ID: Identity + 'w>(
        wire: &mut Self::Connection<'w, ID>,
        done: send::Complete<'a, Self::SendStorage<'w>>,
        _: terminal::Send<'turn, 'd, terminal::Error<'w, Self>, impl Target<'d>>,
    ) -> (
        Option<terminal::Failed<'turn>>,
        send::Availability,
        Option<send::raw::Output<'a, Self::SendStorage<'w>>>,
    )
    where
        Self: 'w,
    {
        use send::Store as _;
        let store = Buffer::consume(done);
        wire.sent(store);
        (
            None,
            send::Availability::Unchanged,
            // SAFETY: this projects the full output of the store from the completion.
            store
                .view()
                .nonempty()
                .map(|view| unsafe { send::raw::Output::new(view) }),
        )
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
            wire.probe.admissions.push(wire.probe.mode.control());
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
        if wire.terminal_control && wire.probe.mode.control() != Control::Stall {
            wire.probe.writes.push(store.bytes.write_slice(b"!"));
            wire.terminal_control = false;
            wire.terminal_inflight = true;
            wire.probe.observe(Event::ControlPrepared);
        }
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
        Poll::Ready(())
    }
}
