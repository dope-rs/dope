use dope_manifold::network::connection::egress::exec::Fallible;
use std::{convert, mem, pin::Pin, rc::Rc};

use dope_core::{
    driver::{self, receive::credit, route},
    io::recv,
    random::Seed,
};
use dope_manifold::network::connection::egress;
use dope_manifold::network::wire;
use dope_manifold::network::wire::receive::scoped;
use dope_manifold::network::wire::{Identity, failure, open, receive as input, terminal};
use dope_manifold::{
    app::receive::{self, Outcome, limits::Budget},
    network::listener::{
        conn,
        handler::{self, Application, failures},
    },
};
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::{
    buffer::{
        bytes::TryRetain,
        hold::limits,
        resident, segments,
        storage::{self, Shared},
    },
    depot::queue::tagged::entry,
};

pub const BODY_LEN: usize = 1024 * 1024;
pub(crate) static QUEUED_BODY: [u8; BODY_LEN] = [0x6b; BODY_LEN];

pub enum State {
    First(egress::NonEmpty<segments::raw::Data<'static>>),
    Second,
    Done,
}

pub struct App {
    pub(crate) state: State,
    pub(crate) opened: Gate,
    pub(crate) first: Gate,
    pub(crate) second: Gate,
    pub(crate) closed: Gate,
    pub(crate) seen: Rc<Trace<Vec<u8>, 16>>,
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for App {
    type Build = convert::Infallible;
    type Conn = ();
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Egress = segments::raw::Data<'static>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Coupled;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        self.opened.hit();
        Ok(())
    }

    fn close(self: Pin<&mut Self>, _: &mut (), _: conn::Id<'d, ID>) {
        self.get_mut().closed.hit();
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Identity, Self::Egress, (), Fallible>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let this = self.get_mut();
        this.seen.record(chunk.as_ref().to_vec());
        match mem::replace(&mut this.state, State::Done) {
            State::First(body) => {
                this.state = State::Second;
                assert!(matches!(this.state, State::Second));
                let mut place = std::mem::MaybeUninit::uninit();
                let body = o3::mem::slot::raw::Vacant::new(&mut place).insert((body, ()));
                assert!(conn.admit(body, driver).is_ok());
                this.first.hit();
            }
            State::Second => {
                conn.close_after();
                this.second.hit();
            }
            State::Done => return Outcome::CloseAfter,
        }
        Outcome::Continue
    }
}

#[derive(Debug)]
pub enum BuildError {
    Owner(storage::AllocError),
    Segments(segments::assembly::Error),
}

impl State {
    pub fn try_body() -> Result<Option<segments::raw::Data<'static>>, BuildError> {
        let mut source = None;
        for _ in 0..BODY_LEN / 4096 {
            let owner = Shared::try_copy(&[0x5a; 4096]).map_err(BuildError::Owner)?;
            if let Some(data) = segments::raw::Data::new(storage::Shared::<resident::State<'_>>::from(owner)) {
                segments::raw::Data::try_extend(&mut source, data)
                    .map_err(|error| BuildError::Segments(error.into_parts().1))?;
            }
        }
        Ok(source)
    }
}

#[derive(Default)]
pub struct DynamicState {
    pub(crate) phase: u8,
    pub(crate) prefix_completions: usize,
}

pub struct DynamicApp<const DRAIN: bool = true> {
    pub(crate) gated: bool,
    pub(crate) first: Gate,
    pub(crate) prefix: Gate,
    pub(crate) drained: Gate,
    pub(crate) second: Gate,
    pub(crate) closed: Gate,
    pub(crate) seen: Rc<Trace<Vec<u8>, 16>>,
}

impl<'w, 'd: 'w, ID: route::Identity, const DRAIN: bool> Application<'w, 'd, ID>
    for DynamicApp<DRAIN>
{
    type Build = convert::Infallible;
    type Conn = (DynamicState, bool);
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Scoped<true>;
    const DRAIN_NOTIFY: bool = true;
    const NOTIFY: bool = true;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok((DynamicState::default(), self.gated))
    }

    fn is_gated(conn: &Self::Conn) -> bool {
        conn.1
    }

    fn is_blocked(
        self: Pin<&Self>,
        state: &Self::Conn,
        _: conn::Ref<'_, 'w, 'd, ID, Identity>,
    ) -> bool {
        state.0.phase == 1
    }

    fn close(self: Pin<&mut Self>, state: &mut Self::Conn, _: conn::Id<'d, ID>) {
        assert_eq!(state.0.phase, 4);
    }

    fn retired(
        self: Pin<&mut Self>,
        state: &mut (DynamicState, bool),
        conn: conn::Retired<'_, 'd, ID>,
    ) {
        assert_eq!(state.0.phase, 4);
        assert!(conn.failure().is_none() && conn.transmit().is_none());
        assert_eq!(conn.response_len(), 0);
        self.closed.hit();
    }

    fn send(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        _: &mut driver::Local<'d>,
    ) {
        let this = self.get_mut();
        let state = &mut state.0;
        state.prefix_completions += 1;
        this.prefix.hit();
        if matches!(conn.pending_output(), egress::Pending::Absent) {
            assert!(!this.gated || !DRAIN);
            this.drained(state);
            if !this.gated {
                state.phase = 4;
                conn.close_after();
            }
        }
    }

    fn drains(_: &Self::Conn) -> bool {
        DRAIN
    }

    fn send_drained(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        _: conn::Drained<'_, 'w, 'd, ID, Identity>,
    ) -> handler::PostDrain {
        assert!(state.1);
        state.1 = false;
        self.get_mut().drained(&mut state.0);
        handler::PostDrain::Idle
    }

    fn retention(&self) -> Budget {
        Budget::new(limits::Bound::new(0), 4096)
    }

    fn receive<'s, R: o3::buffer::bytes::TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        chunk: scoped::Input<'s, 'w, 'd, Identity>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Outcome, scoped::Pending<'s>>
    where
        'w: 's,
    {
        let this = self.get_mut();
        let head = chunk.head().expect("scoped data");
        this.seen.record(head.input().as_ref().to_vec());
        let state = &mut state.0;
        assert!(state.phase <= 1 || (matches!(state.phase, 2 | 3) && state.prefix_completions > 0));
        match state.phase {
            0 => {
                state.phase = 1;
                let body = egress::NonEmpty::from_array(&QUEUED_BODY);
                assert_eq!(state.phase, 1);
                let mut place = std::mem::MaybeUninit::uninit();
                let body = o3::mem::slot::raw::Vacant::new(&mut place).insert((body, ()));
                assert!(conn.admit(body, driver).is_ok());
                this.first.hit();
                if this.gated {
                    return Err(head.defer());
                }
            }
            1 if !this.gated => this.second.hit(),
            2 => {
                state.phase = 3;
            }
            3 => {
                state.phase = 4;
                conn.close_after();
                this.second.hit();
            }
            _ => return Ok(Outcome::CloseAfter),
        }
        head.finish().expect("finish input").settle()?;
        Ok(Outcome::Continue)
    }
}

impl<const DRAIN: bool> DynamicApp<DRAIN> {
    fn drained(&mut self, state: &mut DynamicState) {
        assert_eq!(state.phase, 1);
        state.phase = 2;
        self.drained.hit();
    }
}

pub struct BorrowedWire(pub Rc<Trace<bool, 16>>);
pub struct Reserved;
pub enum Blocked {}

impl input::reserve::Completion for Reserved {
    fn complete(self) {}
}

impl input::reserve::Registration for Blocked {
    fn commit(self) {
        match self {}
    }
}

impl<'d, ID: route::Identity> input::reserve::Wait<'d, ID, BorrowedWire> for Blocked {
    type Registration = Self;

    fn register(
        self,
        _: credit::Pending<'d, ID>,
    ) -> Result<Self, entry::Error<route::table::conn::Capacity>> {
        match self {}
    }
}

impl input::reserve::Try<BorrowedWire> for BorrowedWire {
    type Block<'a, 'w, 'd, ID: route::Identity + 'w>
        = Blocked
    where
        'd: 'w,
        'w: 'a;
    type Transaction<'a, 'w, 'd, ID: route::Identity + 'w>
        = Reserved
    where
        'd: 'w,
        'w: 'a;

    fn try_reserve<'a, 'w, 'd, ID: route::Identity + 'w>(
        _: &'a mut Identity,
        send: Option<&'a mut ()>,
        run: &'a mut BorrowedWire,
    ) -> input::reserve::Outcome<Reserved, Blocked, terminal::Error<'w, BorrowedWire>>
    where
        'd: 'w,
        'w: 'a,
    {
        run.0.record(send.is_some());
        input::reserve::Outcome::Ready(Reserved)
    }

    fn cancel<'w, 'd: 'w, ID: route::Identity + 'w>(_: &mut BorrowedWire, _: credit::Id<'d, ID>) {}

    fn release_recv<'w, 'd: 'w, ID: route::Identity + 'w>(_: &mut BorrowedWire) {}

    fn release_send<'w, 'd: 'w, ID: route::Identity + 'w>(_: &mut BorrowedWire) {}
}

impl input::Policy<BorrowedWire> for BorrowedWire {
    type Batch<'input> = std::option::IntoIter<&'input [u8]>;
    type Cursor<'w, 'd>
        = recv::Shared<'d>
    where
        'd: 'w;
    type Native<'w, 'd>
        = input::Chunk<'w, 'd, BorrowedWire, input::mode::Disabled>
    where
        'd: 'w;
    type Eof = input::eof::Clean;
    type Reserve = input::reserve::Waiting<Self>;
    type Credit = input::mode::Disabled;
    type Discard = input::mode::Disabled;
    type Publication = input::publication::Raw;

    fn process<'a, 'input, 'w, 'd, ID: route::Identity + 'w>(
        txn: Reserved,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, BorrowedWire>>,
    ) -> Self::Batch<'input>
    where
        'd: 'w,
        'w: 'a + 'input,
    {
        input::reserve::Completion::complete(txn);
        let output = Some(&*bytes).into_iter();
        drop(end);
        output
    }

    fn read_lease<'a, 'w, 'd, ID: route::Identity + 'w>(
        txn: Reserved,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, BorrowedWire>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        'd: 'w,
        'w: 'a,
    {
        input::reserve::Completion::complete(txn);
        let output = Some(input::Chunk::from_raw(bytes.into_shared()));
        drop(end);
        output
    }
}

impl<'w, 'd: 'w, ID: route::Identity + 'w> open::Runtime<'w, 'd, BorrowedWire, ID>
    for BorrowedWire
{
    fn try_open(&mut self) -> Result<Option<(Identity, ())>, open::Error<'w, BorrowedWire>> {
        Ok(Some((Identity, ())))
    }
}

impl wire::Spec for BorrowedWire {
    type Connection<'w, ID: route::Identity + 'w> = Identity;
    type Storage<ID: route::Identity> = ();
    type Binding<'w, ID: route::Identity + 'w> = Self;
    type Runtime<'w, 'd, ID: route::Identity + 'w>
        = Self
    where
        'd: 'w;
    type SendStorage<'w> = ();
    type OpenFailure = failure::Never;
    type TerminalFailure = failure::Never;
    type Bootstrap = Self;
    type Receive = Self;
    type Reclaim = wire::send::reclaim::OnComplete;
}

pub struct BorrowedApp {
    pub(crate) first: Gate,
    pub(crate) second: Gate,
    pub(crate) sent: Gate,
    pub(crate) closed: Gate,
    pub(crate) seen: Rc<Trace<u8, 16>>,
    pub(crate) written: Rc<Trace<bool, 1>>,
    pub(crate) released: Rc<Trace<bool, 1>>,
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for BorrowedApp {
    type Build = convert::Infallible;
    type Conn = ();
    type Wire = BorrowedWire;
    type WireFailure = failures::Close;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Borrowed;

    fn released(
        self: Pin<&mut Self>,
        _: conn::Id<'d, ID>,
        body: o3::mem::slot::Occupied<'_, Self::Egress>,
        _: Self::EgressTag,
        cause: handler::Disposition,
    ) {
        drop(body);
        self.released.record(cause == handler::Disposition::Sent);
        self.sent.hit();
    }

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn close(self: Pin<&mut Self>, _: &mut (), _: conn::Id<'d, ID>) {
        self.closed.hit();
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: conn::Ctx<'_, 'w, 'd, ID, BorrowedWire, storage::Shared<resident::State<'d>>, (), Fallible>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        for &byte in chunk.as_ref() {
            self.seen.record(byte);
        }
        match chunk.as_ref() {
            b"A" => {
                let body = egress::NonEmpty::from_array(&QUEUED_BODY);
                let mut place = std::mem::MaybeUninit::uninit();
                let body = o3::mem::slot::raw::Vacant::new(&mut place).insert((body, ()));
                let done = conn.admit(body, driver);
                self.written.record(done.is_ok());
                self.first.hit();
            }
            b"B" => self.second.hit(),
            _ => return Outcome::CloseAfter,
        }
        Outcome::Continue
    }
}
