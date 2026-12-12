use dope_core::driver::receive::Target;
use {
    crate::common::Buffer,
    dope_core::driver::{
        self, Seed,
        receive::credit,
        route::{Identity, table::conn::Capacity},
    },
    dope_manifold::{
        app::receive::{Borrowed, Delivery, Failure, Outcome},
        network::{
            conn::{Cause, egress::exec::Fallible, pool::recv::storage},
            listener::handler::{Application, events, failures},
            wire::{
                self, failure, open,
                receive::{self, eof, mode, publish, reserve},
                send::{self, progress},
                terminal,
            },
        },
    },
    dope_test::harness::{
        observe::VecCellExt as _,
        signals::{Gate, Progress as _},
    },
    o3::{
        buffer::{bytes::TryRetain, resident, storage::Shared},
        depot::queue::tagged::entry,
    },
    std::{cell::Cell, convert, option, pin::Pin, rc::Rc, task::Poll},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Seen {
    Data(usize),
    Eof,
}

#[derive(Default)]
pub struct State {
    pub attempts: Gate,
    pub release: Gate,
    pub seen: Cell<Vec<Seen>>,
    pub truncated: Cell<bool>,
}

#[derive(Debug)]
pub struct Truncated;

impl failure::Errors<failure::Terminal> for Wire {
    type Error<'d>
        = Truncated
    where
        Self: 'd;
}

pub struct Wire(Rc<State>);
pub struct Wait;
pub struct Retry<'d, ID: Identity>(credit::Pending<'d, ID>);
pub struct Recv;

impl<'d, ID: Identity> reserve::Wait<'d, ID> for Wait {
    type Registration = Retry<'d, ID>;

    fn register(
        self,
        credit: credit::Pending<'d, ID>,
    ) -> Result<Self::Registration, entry::Error<Capacity>> {
        Ok(Retry(credit))
    }
}

impl<ID: Identity> reserve::Registration for Retry<'_, ID> {
    fn commit(self) {
        self.0.claim().retry();
    }
}

impl reserve::Kind<Wire> for Recv {
    type Store<M: storage::raw::Mode> = mode::Enabled;
    type Failure<'w> = terminal::Error<'w, Wire>;
    type Block<'a, 'w, 'd, ID: Identity + 'w, M: storage::raw::Mode>
        = reserve::Waiting<Wait>
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a;
    type Transaction<'a, 'w, 'd, ID: Identity + 'w>
        = &'a mut Wire
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a;

    fn reserve<'a, 'w, 'd, ID: Identity + 'w, M: storage::raw::Mode>(
        wire: &'a mut Wire,
        _: Option<&'a mut Buffer<64>>,
        _: &'a mut Rc<State>,
    ) -> reserve::Outcome<
        Self::Transaction<'a, 'w, 'd, ID>,
        Self::Block<'a, 'w, 'd, ID, M>,
        terminal::Error<'w, Wire>,
    >
    where
        Wire: 'w,
        'd: 'w,
        'w: 'a,
    {
        wire.0.attempts.hit();
        if wire.0.release.hits() == 0 {
            reserve::Outcome::Blocked(reserve::Waiting(Wait))
        } else {
            reserve::Outcome::Ready(wire)
        }
    }
}

impl receive::Policy<Wire> for Recv {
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
    type Reserve = Self;
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = publish::Raw;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut Wire,
        bytes: &'input mut [u8],
        _: terminal::Both<'_, 'd, terminal::Error<'w, Wire>, impl Target<'d>>,
    ) -> Self::Batch<'input>
    where
        'd: 'w,
        'w: 'a + 'input,
    {
        wire.0.seen.push(Seen::Data(bytes.len()));
        Some(&*bytes).into_iter()
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        wire: &'a mut Wire,
        bytes: crate::common::Received<'d>,
        _: terminal::Both<'_, 'd, terminal::Error<'w, Wire>, impl Target<'d>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        'd: 'w,
        'w: 'a,
    {
        wire.0.seen.push(Seen::Data(bytes.as_ref().len()));
        Some(receive::Chunk::from_raw(bytes.into()))
    }
}

impl eof::Eof<Wire> for Recv {
    fn eof<'w, 'd: 'w, ID: Identity + 'w>(
        wire: &mut Wire,
        end: terminal::Send<'_, 'd, terminal::Error<'w, Wire>, impl Target<'d>>,
    ) {
        wire.0.seen.push(Seen::Eof);
        end.terminal(if wire.0.truncated.get() {
            terminal::Terminal::Failed(terminal::Error::from_cause(Truncated))
        } else {
            terminal::Terminal::Clean
        });
    }
}

impl<'w, 'd: 'w, ID: Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for Rc<State> {
    fn try_open(&mut self) -> Result<Option<(Wire, Buffer<64>)>, open::Error<'w, Wire>> {
        Ok(Some((Wire(Rc::clone(self)), Buffer::default())))
    }
}

impl wire::Spec for Wire {
    type Connection<'d, ID: Identity + 'd>
        = Self
    where
        Self: 'd;
    type Storage<ID: Identity> = ();
    type Binding<'d, ID: Identity + 'd>
        = Rc<State>
    where
        Self: 'd;
    type Runtime<'w, 'd, ID: Identity + 'w>
        = Rc<State>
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
    type Receive = Recv;

    fn encode<'input, 'w, ID: Identity + 'w, I: send::Source<'input>>(
        _: &mut Self::Connection<'w, ID>,
        store: &mut Self::SendStorage<'w>,
        input: &mut progress::Input<'input, I>,
    ) -> Poll<Result<(), terminal::Error<'w, Self>>>
    where
        Self: 'w,
    {
        store.prepare(input);
        Poll::Ready(Ok(()))
    }
}

#[derive(Clone, Copy)]
pub enum Reply {
    Continue,
    Close,
    Fail,
}

pub struct App {
    pub(crate) retired: Gate,
    pub(crate) reply: Reply,
    pub(crate) causes: Rc<Cell<Vec<Cause>>>,
}

impl<'w, 'd: 'w, ID: Identity> failures::Policy<'w, 'd, App, ID> for Truncated {
    fn open_failed(_: Pin<&mut App>, cause: failures::Open<'w, Wire>) {
        if let failures::Open::Wire(cause) = cause {
            cause.eliminate()
        }
    }

    fn wire_failed(
        _: Pin<&mut App>,
        _: &mut (),
        _: crate::common::Context<'_, 'w, 'd, ID, App>,
        cause: terminal::Error<'w, Wire>,
    ) {
        assert!(matches!(cause.into_parts(), (Truncated, None)));
    }
}

impl<'w, 'd: 'w, ID: Identity> Application<'w, 'd, ID> for App {
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = Wire;
    type Native = crate::common::Fixed;
    type WireFailure = Truncated;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = Delivery<Borrowed, false, false>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
        chunk: R,
        _: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        assert!(!chunk.as_ref().is_empty());
        match self.reply {
            Reply::Continue => Outcome::Continue,
            Reply::Close => Outcome::CloseAfter,
            Reply::Fail => Outcome::Failed(Failure::Contract),
        }
    }
}

impl<'w, 'd: 'w, ID: Identity> events::Closing<'w, 'd, ID, Self> for App {
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        let this = self.as_ref().get_ref();
        match end {
            events::End::Closing { cause, .. } => this.causes.push(cause),
            events::End::Retired(conn) => {
                this.causes.push(conn.cause());
                this.retired.hit();
            }
        }
    }
}
