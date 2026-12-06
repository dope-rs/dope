use std::task;

use dope_core::driver::{
    self,
    route::{Identity, KeyTag},
    schedule::{app::Work, ready},
};
use o3::{
    base::{cell::region, marker::ThreadBound, time::Positive},
    buffer::{self, hold, resident},
};

use crate::{
    app::receive::Failure,
    client::{
        app::{self, resume},
        close, conn,
    },
    network::{
        conn::egress::{self, metadata::Queue},
        wire,
    },
};

use codec::{
    Codec as _,
    staging::{self, Buffer as _},
};
use response::work;

pub mod codec;
pub mod ingress;
pub mod response;

pub struct Connection<'w, 'd: 'w, ID, N, W>
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
    N: app::Application<'w, 'd, W, ID>,
{
    pub(in crate::client) input: <N::Continuation as resume::Mode<'w, 'd, W, N, ID>>::Input,
    pub(in crate::client) _bound: ThreadBound,
    pub(in crate::client) conn_state: N::ConnState,
    pub(in crate::client) continuation:
        <N::Continuation as resume::Mode<'w, 'd, W, N, ID>>::Pending,
}

impl<'w, 'd: 'w, ID, N, W> AsMut<N::ConnState> for Connection<'w, 'd, ID, N, W>
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
    N: app::Application<'w, 'd, W, ID>,
{
    fn as_mut(&mut self) -> &mut N::ConnState {
        &mut self.conn_state
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Input {
    Empty,
    Partial,
    Yield,
    Blocked,
}

pub trait Observation<'d, A, S, ID: Identity = KeyTag<0>> {
    type Receipt: Default;

    fn receipt(
        _: &A,
        _: conn::Id<'d, ID>,
        _: &S,
        _: &region::Token<region::Identity<'d>>,
    ) -> Self::Receipt {
        Self::Receipt::default()
    }

    fn inbound(
        _: &A,
        _: conn::Id<'d, ID>,
        _: &S,
        _: Positive,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        app::Inbound::Quiescent
    }
}

impl<'d, A, S, ID: Identity> Observation<'d, A, S, ID> for () {
    type Receipt = ();
}

pub type Destination<'a, 'd, ID, B> = (conn::Id<'d, ID>, ready::Target<'d>, Queue<'a, 'd, B>);

pub trait Parser<'w, 'd: 'w, W, ID: Identity + 'd = KeyTag<0>>:
    app::Application<'w, 'd, W, ID, Continuation = resume::Retained>
where
    W: wire::Spec + 'd,
{
    type Observation: Observation<'d, Self, Self::ConnState, ID>;
    type Codec: codec::Codec;
    type Pending: response::Resume<'d, Self, Self::ConnState, ID>;

    fn received(
        &mut self,
        receipt: <Self::Observation as Observation<'d, Self, Self::ConnState, ID>>::Receipt,
        _: bool,
        _: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        _: &conn::Closing,
        _: &mut region::Token<region::Identity<'d>>,
    ) {
        drop(receipt);
    }

    fn clear_send(
        &mut self,
        _: conn::Id<'d, ID>,
        _: &Self::ConnState,
        _: close::Reason,
        _: Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        egress::Cleared::Done
    }

    fn quarantine(
        &self,
        id: conn::Id<'d, ID>,
        state: &mut Self::ConnState,
        reason: close::Reason,
        region: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    );

    fn codec(&self) -> &Self::Codec;

    fn decode<A: work::Admission>(
        &mut self,
        conn: &mut Connection<'w, 'd, ID, Self, W>,
        destination: Destination<'_, 'd, ID, Self::Send>,
        budget: &resident::Budget<'d>,
        work: &mut A,
        close: &conn::Closing,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, Failure>;

    fn decode_eof<A: work::Admission>(
        &mut self,
        conn: &mut Connection<'w, 'd, ID, Self, W>,
        destination: Destination<'_, 'd, ID, Self::Send>,
        budget: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        driver: &mut driver::Local<'d>,
    ) -> Result<bool, Failure>;
}

type Parts<'a, 'd, C, S, A, P> = (
    &'a mut <C as codec::Codec>::Storage<S>,
    &'a mut <C as codec::Codec>::State<'d>,
    &'a mut A,
    &'a mut response::raw::Pending<P>,
);

impl<'w, 'd: 'w, ID, N, W> Connection<'w, 'd, ID, N, W>
where
    ID: Identity + 'd,
    W: wire::Spec + 'd,
    N: Parser<'w, 'd, W, ID>,
{
    pub fn parts(
        &mut self,
    ) -> Parts<
        '_,
        'd,
        N::Codec,
        impl hold::raw::Retain<'d> + buffer::raw::Consume,
        N::ConnState,
        N::Pending,
    > {
        (
            &mut self.input.0,
            &mut self.input.1,
            &mut self.conn_state,
            &mut self.continuation,
        )
    }

    pub fn limit(&self) -> staging::Limit {
        N::Codec::source(&self.input.0).stage.limit()
    }

    pub fn direct(&mut self) -> &mut response::raw::Pending<N::Pending> {
        N::Codec::edit(&mut self.input.0).0.direct();
        &mut self.continuation
    }

    pub fn restart(&mut self, codec: &N::Codec) -> &mut response::raw::Pending<N::Pending> {
        let (storage, state) = &mut self.input;
        codec.restart(storage, state).0.direct();
        &mut self.continuation
    }

    pub(in crate::client) fn is_empty(&self) -> bool {
        let source = N::Codec::source(&self.input.0);
        source.as_ref().is_empty()
            && !matches!(
                &source.received,
                codec::Received::Staged { pending: Some(chunk), .. }
                    if !chunk.as_ref().is_empty()
            )
    }

    pub(in crate::client) fn discard(&mut self, codec: &N::Codec) {
        let (storage, state) = &mut self.input;
        let source = if matches!(
            N::Codec::source(storage).received,
            codec::Received::Chunk { active: true, .. }
        ) {
            codec.restart(storage, state)
        } else {
            N::Codec::edit(storage)
        };
        match &mut source.0.received {
            codec::Received::Staged { pending, .. } => *pending = None,
            codec::Received::Vacant(_) => {}
            received => *received = codec::Received::Vacant(&[]),
        }
    }

    pub fn clear(&mut self, codec: &N::Codec) -> &mut response::raw::Pending<N::Pending> {
        let (storage, state) = &mut self.input;
        let source = codec.restart(storage, state).0;
        source.received = codec::Received::Vacant(&[]);
        if let Some(stage) = source.stage.buffered() {
            stage.clear();
        }
        &mut self.continuation
    }

    pub fn next<A: work::Admission>(
        &mut self,
        work: &mut A,
        duplex: bool,
    ) -> Result<bool, Failure> {
        let source = N::Codec::edit(&mut self.input.0).0;
        if duplex && let codec::Received::Staged { target, .. } = &mut source.received {
            *target = None;
        }
        if !source.prepare()? {
            return Ok(false);
        }
        Ok(self.admit(work).is_ready())
    }

    pub fn admit<A: work::Admission>(&mut self, work: &mut A) -> task::Poll<()> {
        let grant = work.admit();
        if grant.is_pending() {
            self.continuation = response::raw::Pending::InputReady;
        }
        grant
    }

    pub fn preserve(&mut self) -> Result<(), Failure> {
        N::Codec::edit(&mut self.input.0).0.preserve(None)?;
        Ok(())
    }

    pub fn wait(&mut self, target: Option<usize>) -> Result<bool, Failure> {
        let source = N::Codec::edit(&mut self.input.0).0;
        let left = source.as_ref().len();
        let target = match target {
            Some(target) => {
                let staging::Bound::Buffered(limit) = source.stage.limit().0 else {
                    return Err(Failure::ParseCapacity);
                };
                if target <= left || target > limit.get() as usize {
                    return Err(Failure::ParseCapacity);
                }
                Some(codec::Exact::from_valid(target))
            }
            None => {
                match source.stage.limit().0 {
                    staging::Bound::Buffered(limit) if left >= limit.get() as usize => {
                        return Err(Failure::ParseCapacity);
                    }
                    staging::Bound::Direct if left != 0 => {
                        return Err(Failure::ParseCapacity);
                    }
                    staging::Bound::Buffered(_) | staging::Bound::Direct => {}
                }
                None
            }
        };
        source.preserve(target)
    }

    pub fn wait_eof(&mut self) -> Result<bool, Failure> {
        let source = N::Codec::edit(&mut self.input.0).0;
        if let staging::Bound::Buffered(retained) = source.stage.limit().0
            && source.as_ref().len() == retained.get() as usize
        {
            return match source.preserve(Some(codec::Exact::from_valid(retained.get() as usize))) {
                Ok(false) => Ok(false),
                Ok(true) => Err(Failure::ParseCapacity),
                Err(error) => Err(error),
            };
        }
        self.wait(None)
    }
}
