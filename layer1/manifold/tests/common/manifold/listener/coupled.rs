use dope_manifold::network::conn::egress::exec::Fallible;
use std::net::IpAddr;
use std::{
    convert::{self, Infallible},
    mem::{self, MaybeUninit},
    option,
    pin::Pin,
    rc::Rc,
};

use dope_core::driver::{self, Seed, route};
use dope_manifold::network::conn::{egress, pool::recv::storage};
use dope_manifold::network::wire;
use dope_manifold::network::wire::receive::{self, eof, mode, publish, reserve, scoped};
use dope_manifold::network::wire::{Identity, failure, open, send::reclaim, terminal};
use dope_manifold::{
    app::receive::{Borrowed, Coupled, Failure, Outcome, Scoped, limits::Budget},
    network::listener::{
        conn,
        handler::{self, Application, events, failures},
    },
};
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::{
    buffer::{
        bytes::TryRetain,
        hold::limits,
        resident,
        segments::{self, assembly},
        storage::{AllocError, Shared},
        write::consume::scope,
    },
    mem::slot,
};

pub const BODY_LEN: usize = 1024 * 1024;
pub(crate) static QUEUED_BODY: [u8; BODY_LEN] = [0x6b; BODY_LEN];

pub enum State<'source> {
    First(egress::NonEmpty<segments::raw::Data<'source>>),
    Second,
    Done,
}

pub struct App<'source> {
    pub(crate) state: State<'source>,
    pub(crate) opened: Gate,
    pub(crate) first: Gate,
    pub(crate) second: Gate,
    pub(crate) closed: Gate,
    pub(crate) seen: Rc<Trace<Vec<u8>, 16>>,
}

impl<'source: 'd, 'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for App<'source> {
    type Build = convert::Infallible;
    type Conn = ();
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = segments::raw::Data<'source>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = Coupled;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
        self.opened.hit();
        Ok(())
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
                let mut place = MaybeUninit::uninit();
                let body = slot::raw::Vacant::new(&mut place).insert((body, ()));
                assert!(conn.try_send(body, driver).is_ok());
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

impl<'source: 'd, 'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self>
    for App<'source>
{
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        if let events::End::Closing(_) = end {
            self.get_mut().closed.hit();
        }
    }
}

#[derive(Debug)]
pub enum BuildError {
    Owner(AllocError),
    Segments(assembly::Error),
}

impl<'source> State<'source> {
    pub fn try_body() -> Result<Option<segments::raw::Data<'source>>, BuildError> {
        let mut source = None;
        for _ in 0..BODY_LEN / 4096 {
            let owner = Shared::try_copy(&[0x5a; 4096]).map_err(BuildError::Owner)?;
            if let Some(data) = segments::raw::Data::new(Shared::<resident::State<'_>>::from(owner))
            {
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
    pub(crate) seen: Rc<Trace<Result<Vec<u8>, scope::Error>, 16>>,
}

impl<'w, 'd: 'w, ID: route::Identity, const DRAIN: bool> Application<'w, 'd, ID>
    for DynamicApp<DRAIN>
{
    type Build = convert::Infallible;
    type Conn = (DynamicState, bool);
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = Scoped<true>;
    const NOTIFY: bool = true;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
        Ok((DynamicState::default(), self.gated))
    }

    fn is_blocked(
        self: Pin<&Self>,
        state: &Self::Conn,
        _: conn::Ref<'_, 'w, 'd, ID, Identity>,
        pending: egress::Pending,
    ) -> bool {
        state.1 && (state.0.phase == 1 || matches!(pending, egress::Pending::Present))
    }

    fn retention(&self) -> Budget {
        Budget::new(limits::Bound::new(0), 4096)
    }

    fn receive<'s, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Self::Conn,
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Identity, Shared<resident::State<'d>>, (), Fallible>,
        chunk: scoped::Input<'s, 'w, 'd, Identity>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Outcome, scoped::Pending<'s>>
    where
        'w: 's,
    {
        let this = self.get_mut();
        let Some(head) = chunk.head() else {
            return Ok(Outcome::Failed(Failure::Contract));
        };
        this.seen.record(Ok(head.input().as_ref().to_vec()));
        let state = &mut state.0;
        assert!(state.phase <= 1 || (matches!(state.phase, 2 | 3) && state.prefix_completions > 0));
        match state.phase {
            0 => {
                state.phase = 1;
                let body = egress::NonEmpty::from_array(&QUEUED_BODY);
                let mut place = MaybeUninit::uninit();
                let body = slot::raw::Vacant::new(&mut place).insert((body, ()));
                assert!(conn.try_send(body, driver).is_ok());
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
        let next = match head.finish() {
            Ok(next) => next,
            Err(cause) => {
                this.seen.record(Err(cause));
                return Ok(Outcome::Failed(Failure::Contract));
            }
        };
        next.settle()?;
        Ok(Outcome::Continue)
    }
}

impl<'w, 'd: 'w, ID: route::Identity, const DRAIN: bool> events::Activity<'w, 'd, ID, Self>
    for DynamicApp<DRAIN>
{
    fn wake(
        self: Pin<&mut Self>,
        state: &mut (DynamicState, bool),
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Identity, Shared<resident::State<'d>>, (), Fallible>,
        _: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Sent = reason {
            conn = if state.1 && DRAIN {
                match conn.try_drain() {
                    Ok(_) => {
                        state.1 = false;
                        self.get_mut().drained(&mut state.0);
                        return;
                    }
                    Err(conn) => conn,
                }
            } else {
                conn
            };
            let this = self.get_mut();
            let state = &mut state.0;
            state.prefix_completions += 1;
            this.prefix.hit();
            if matches!(conn.pending(), egress::Pending::Absent) {
                assert!(!this.gated || !DRAIN);
                this.drained(state);
                if !this.gated {
                    state.phase = 4;
                    conn.close_after();
                }
            }
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity, const DRAIN: bool> events::Closing<'w, 'd, ID, Self>
    for DynamicApp<DRAIN>
{
    fn closing(
        self: Pin<&mut Self>,
        state: &mut (DynamicState, bool),
        end: events::End<'_, 'd, ID>,
    ) {
        match end {
            events::End::Closing(_) => {
                assert_eq!(state.0.phase, 4);
            }
            events::End::Retired(conn) => {
                assert_eq!(state.0.phase, 4);
                assert!(conn.failure().is_none() && conn.transmit().is_none());
                assert_eq!(conn.response_len(), 0);
                self.closed.hit();
            }
        }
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
impl reserve::Kind<BorrowedWire> for BorrowedWire {
    type Store<M: storage::raw::Mode> = M;
    type Block<'a, 'w, 'd, ID: route::Identity + 'w, M: storage::raw::Mode>
        = Infallible
    where
        'd: 'w,
        'w: 'a;
    type Transaction<'a, 'w, 'd, ID: route::Identity + 'w>
        = ()
    where
        'd: 'w,
        'w: 'a;
    type Failure<'w> = Infallible;

    fn reserve<'a, 'w, 'd, ID: route::Identity + 'w, M: storage::raw::Mode>(
        _: &'a mut Identity,
        send: Option<&'a mut ()>,
        run: &'a mut BorrowedWire,
    ) -> reserve::Outcome<(), Infallible, Infallible>
    where
        'd: 'w,
        'w: 'a,
    {
        run.0.record(send.is_some());
        reserve::Outcome::Ready(())
    }
}

impl receive::Policy<BorrowedWire> for BorrowedWire {
    type Batch<'input> = option::IntoIter<&'input [u8]>;
    type Cursor<'w, 'd>
        = crate::common::Shared<'d>
    where
        'd: 'w;
    type Native<'w, 'd>
        = receive::Chunk<'w, 'd, BorrowedWire, mode::Disabled>
    where
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = Self;
    type Credit = mode::Disabled;
    type Discard = mode::Disabled;
    type Publication = publish::Raw;

    fn process<'a, 'input, 'w, 'd, ID: route::Identity + 'w>(
        (): (),
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, BorrowedWire>>,
    ) -> Self::Batch<'input>
    where
        'd: 'w,
        'w: 'a + 'input,
    {
        let output = Some(&*bytes).into_iter();
        drop(end);
        output
    }

    fn read_lease<'a, 'w, 'd, ID: route::Identity + 'w>(
        (): (),
        bytes: crate::common::Received<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, BorrowedWire>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        'd: 'w,
        'w: 'a,
    {
        let output = Some(receive::Chunk::from_raw(bytes.into()));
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
    type Reclaim = reclaim::OnComplete;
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
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = Borrowed;

    fn released(
        self: Pin<&mut Self>,
        _: conn::Id<'d, ID>,
        body: slot::Occupied<'_, Self::Egress>,
        _: Self::EgressTag,
        cause: handler::Disposition,
    ) {
        drop(body);
        self.released.record(cause == handler::Disposition::Sent);
        self.sent.hit();
    }

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: conn::Ctx<
            '_,
            'w,
            'd,
            ID,
            BorrowedWire,
            Shared<resident::State<'d>>,
            (),
            Fallible,
        >,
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
                let mut place = MaybeUninit::uninit();
                let body = slot::raw::Vacant::new(&mut place).insert((body, ()));
                let done = conn.try_send(body, driver);
                self.written.record(done.is_ok());
                self.first.hit();
            }
            b"B" => self.second.hit(),
            _ => return Outcome::CloseAfter,
        }
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for BorrowedApp {
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        if let events::End::Closing(_) = end {
            self.closed.hit();
        }
    }
}
