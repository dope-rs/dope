use dope_test::alloc::Tracker;
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use {
    dope_core::driver::{self, Seed, route},
    dope_manifold::{
        app::receive::{self, Outcome},
        network::{
            conn::{
                Stated,
                egress::{self, exec},
            },
            listener::{
                conn::write::{self, error},
                handler::{Application, events, failures},
                native,
            },
            wire::Identity,
        },
    },
    dope_test::harness::signals::Gate,
    o3::buffer::{
        bytes::TryRetain,
        resident::{self, bound::Unbounded},
        storage,
        write::{Sink as _, consume},
    },
    std::{cell::RefCell, convert, mem, pin::Pin},
};

pub const FIRST: &[u8; 13] = b"first-direct;";
pub const SECOND: &[u8; 14] = b"second-direct;";
pub const THIRD: &[u8; 13] = b"third-direct;";

type Payload<'d> = storage::Shared<resident::State<'d>>;
type Mode = exec::Guaranteed<Unbounded>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum State {
    #[default]
    First,
    Second,
    Third,
    Done,
}

#[derive(Debug)]
pub enum Failure {
    Admission(error::Admission),
    Prefix(consume::Error),
    MissingWork,
    Publish(egress::Failure),
}

pub struct Body<'h, N> {
    pub(crate) gate: Gate,
    pub(crate) sent: Gate,
    pub(crate) first_header: bool,
    pub(crate) second: RefCell<Vec<(&'h [u8], storage::Shared)>>,
    pub(crate) failure: &'h RefCell<Option<Failure>>,
    pub(crate) _native: PhantomData<fn() -> N>,
}

impl<N: native::Policy> Body<'_, N> {
    fn record(&self, cause: Failure) {
        self.failure.borrow_mut().get_or_insert(cause);
    }

    fn submit<'d, ID: route::Identity>(
        &self,
        state: &mut State,
        conn: &mut crate::common::Context<'_, '_, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Failure> {
        let (header, body, next): (&[u8], Option<Payload<'d>>, _) = match *state {
            State::First if self.first_header => (&FIRST[..], None, State::Second),
            State::First => (&[], Some(storage::Shared::from(&FIRST[..])), State::Second),
            State::Second => match self.second.borrow_mut().pop() {
                Some((header, body)) => (header, Some(storage::Shared::from(body)), State::Third),
                None => (&[], Some(storage::Shared::from(&SECOND[..])), State::Third),
            },
            State::Third => (&[], Some(storage::Shared::from(&THIRD[..])), State::Done),
            State::Done => {
                conn.close_after(Stated::Handler);
                return Ok(());
            }
        };
        if *state == State::First {
            let before = conn.work().remaining();
            let mut backing = MaybeUninit::uninit();
            let usage = self.first_header.then(Tracker::begin);
            let mut output = write::Turn::<_>::try_admit::<true>(conn, driver, &mut backing)
                .map_err(Failure::Admission)?;
            if let Some(usage) = usage {
                let turn = output.get_mut();
                assert_eq!(turn.written().get(), 0);
                turn.truncate(1);
                let work =
                    write::Turn::finish(output, write::End::Open).ok_or(Failure::MissingWork)?;
                drop(work);
                let usage = usage.finish();
                assert_eq!((usage.allocations, usage.allocated_bytes), (0, 0));
            } else {
                output
                    .get_mut()
                    .header()
                    .write_byte(b'X')
                    .map_err(Failure::Prefix)?;
                drop(output);
            }
            assert_eq!(conn.work().remaining(), before);
        }
        let mut backing = MaybeUninit::uninit();
        let mut output = write::Turn::try_admit::<true>(conn, driver, &mut backing)
            .map_err(Failure::Admission)?;
        if !header.is_empty() || !self.first_header {
            let mut prefix = output.get_mut().header();
            assert_eq!(prefix.remaining(), write::HEADER_CAPACITY);
            let (first, rest) = header.split_at(header.len().min(1));
            prefix.write_slice(first).map_err(Failure::Prefix)?;
            if !rest.is_empty() {
                output
                    .get_mut()
                    .header()
                    .write_slice(rest)
                    .map_err(Failure::Prefix)?;
            }
        }
        *state = next;
        if let Some(body) = body {
            let staged = write::Turn::stage(output, body);
            write::Staged::try_publish(staged, (), write::End::Open).map_err(Failure::Publish)?;
        } else {
            drop(write::Turn::finish(output, write::End::Open));
        }
        Ok(())
    }

    fn abandon<'d, ID: route::Identity>(
        conn: &mut crate::common::Context<'_, '_, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
        input: &[u8],
    ) -> Result<(), Failure> {
        let mut backing = MaybeUninit::uninit();
        let mut output = write::Turn::<_>::try_admit::<true>(conn, driver, &mut backing)
            .map_err(Failure::Admission)?;
        if input == b"!" {
            output
                .get_mut()
                .header()
                .write_byte(b'X')
                .map_err(Failure::Prefix)?;
        }
        mem::forget(output);
        Ok(())
    }
}

impl<'w, 'd: 'w, ID: route::Identity, N: native::Policy> Application<'w, 'd, ID> for Body<'_, N> {
    type Conn = State;
    type Build = convert::Infallible;
    type Wire = Identity;
    type Native = N;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = Payload<'d>;
    type EgressTag = ();
    type EgressMode = Mode;
    type Input = receive::Delivery<receive::Borrowed, false, false>;
    type Peer = ();
    const NOTIFY: bool = true;

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(State::default())
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut State,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let input = chunk.as_ref();
        assert!(!input.is_empty());
        let result = if matches!(input, b"!" | b"?") {
            Self::abandon(&mut conn, driver, input).map(|()| Outcome::CloseAfter)
        } else {
            self.submit(state, &mut conn, driver)
                .map(|()| Outcome::Continue)
        };
        match result {
            Ok(outcome) => outcome,
            Err(cause) => {
                self.record(cause);
                Outcome::CloseAfter
            }
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity, N: native::Policy> events::Activity<'w, 'd, ID, Self>
    for Body<'_, N>
{
    fn wake(
        self: Pin<&mut Self>,
        state: &mut State,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Sent = reason {
            self.sent.hit();
            if let Err(cause) = self.submit(state, &mut conn, driver) {
                self.record(cause);
                conn.close_after(Stated::Handler);
            }
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity, N: native::Policy> events::Closing<'w, 'd, ID, Self>
    for Body<'_, N>
{
    fn closing(self: Pin<&mut Self>, state: &mut State, end: events::End<'_, 'd, ID>) {
        if let events::End::Closing { .. } = end {
            if !self.first_header && self.failure.borrow().is_none() {
                assert_eq!(*state, State::Done);
            }
            self.gate.hit();
        }
    }
}
