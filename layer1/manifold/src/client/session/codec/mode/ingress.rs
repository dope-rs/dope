use codec::{
    mode::{self, raw::Received},
    staging::{self, Buffer},
};
use dope_core::driver::{route::Identity, schedule::app};
use o3::{
    base::marker::ThreadBound,
    buffer::{self, hold, resident},
};

use crate::{
    app::receive::Failure,
    client::session::{self, codec, response, turns},
};

type Stage<'d, C> = <<C as codec::Codec>::Staging as staging::Seal>::Buf<'d>;
type Storage<'d, C, R> =
    <C as codec::Codec>::Storage<mode::raw::Source<'d, Stage<'d, C>, R>>;

/// Owns one cumulative source, its scanner, and the separate protocol controls.
pub struct Ingress<'d, C: codec::Codec, R> {
    pub(in crate::client::session) input: (Storage<'d, C, R>, C::State<'d>),
    _bound: ThreadBound,
}

/// The session admitted input before inspecting its retained source.
#[derive(Clone, Copy)]
pub(in crate::client::session) enum Active {
    Framed,
    Duplex,
}

impl<'d, C: codec::Codec, R> Ingress<'d, C, R>
where
    R: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
{
    pub(in crate::client::session) fn new(
        stage: Stage<'d, C>,
        codec: &C,
        budget: resident::Budget<'d>,
    ) -> Self {
        let state = codec.state(budget);
        let source = mode::raw::Source::new(stage);
        let storage = codec.storage(source, &state);
        Self {
            input: (storage, state),
            _bound: ThreadBound::NEW,
        }
    }

    pub fn parts(
        &mut self,
    ) -> &mut (
        C::Storage<impl buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume>,
        C::State<'d>,
    ) {
        &mut self.input
    }

    pub fn limit(&self) -> staging::Limit {
        C::source(&self.input.0).stage.limit()
    }

    pub fn direct(&mut self) {
        C::edit(&mut self.input.0).0.direct();
    }

    pub(in crate::client::session) fn is_empty(&self) -> bool {
        let source = C::source(&self.input.0);
        buffer::Source::remaining(source) == 0
            && !matches!(
                &source.received,
                Received::Staged { pending: Some(chunk), .. }
                    if buffer::Source::remaining(chunk) != 0
            )
    }

    pub(in crate::client::session) fn try_push(
        &mut self,
        chunk: R,
    ) -> Result<(), R> {
        let (storage, _) = &mut self.input;
        let received = &mut C::edit(storage).0.received;
        match received {
            Received::Vacant(_) => {
                *received = Received::Chunk {
                    chunk,
                    active: false,
                };
                Ok(())
            }
            Received::Staged { pending, .. } if pending.is_none() => {
                *pending = Some(chunk);
                Ok(())
            }
            Received::Staged { .. } | Received::Chunk { .. } => Err(chunk),
        }
    }

    pub(in crate::client::session) fn discard(&mut self, codec: &C) {
        let (storage, state) = &mut self.input;
        let source = if matches!(
            C::source(storage).received,
            Received::Chunk { active: true, .. }
        ) {
            codec.restart(storage, state)
        } else {
            C::edit(storage)
        };
        match &mut source.0.received {
            Received::Staged { pending, .. } => *pending = None,
            Received::Vacant(_) => {}
            received => *received = Received::Vacant(&[]),
        }
    }

    pub fn clear(&mut self, codec: &C) {
        let (storage, state) = &mut self.input;
        let source = codec.restart(storage, state).0;
        source.received = Received::Vacant(&[]);
        if let Some(stage) = source.stage.buffered() {
            stage.clear();
        }
    }

    /// Activates only unconsumed owners; staged appends preserve the existing scanner.
    pub(in crate::client::session) fn prepare(
        &mut self,
        mode: Active,
    ) -> Result<bool, Failure> {
        let (storage, _) = &mut self.input;
        let source = C::edit(storage).0;
        if matches!(mode, Active::Duplex)
            && let Received::Staged { target, .. } = &mut source.received
        {
            *target = None;
        }
        source.prepare()
    }

    pub(in crate::client::session) fn preserve(
        &mut self,
        target: Option<codec::Exact>,
    ) -> Result<bool, Failure> {
        let (storage, _) = &mut self.input;
        C::edit(storage).0.preserve(target)
    }

    pub fn finish<ID: Identity, N>(
        &mut self,
        owner: &mut N,
        ended: Result<
            codec::Finish<<N::Response as response::Plan>::Delivery>,
            <N::Response as response::Plan>::Delivery,
        >,
        state: &mut <N::Response as response::Plan>::Flow,
        work: &mut app::Work<'_, 'd>,
        ctx: &mut turns::Context<'_, 'd, N::ConnState, N::Send, ID>,
    ) -> codec::Run
    where
        N: session::Parser<'d, ID, Codec = C>,
    {
        use response::{Mode as _, Outcome as _, flow::Policy as _};

        let (delivery, end) = match ended {
            Ok(codec::Finish::Empty) => {
                self.clear(owner.codec());
                state.record(true, response::flow::Record::Done);
                return codec::Run::Complete;
            }
            Ok(codec::Finish::CapacityExhausted) => {
                state.record(true, response::flow::Record::Done);
                return codec::Run::Failed(Failure::FinishCapacity);
            }
            Ok(codec::Finish::Item(delivery)) => (delivery, response::flow::End::Continue),
            Err(delivery) => (delivery, response::flow::End::Close),
        };
        if matches!(delivery.disposition(), response::Direct::RetryInput) {
            state.record(true, response::flow::Record::Blocked);
            return codec::Run::Blocked;
        }
        self.clear(owner.codec());
        N::Response::apply(state, owner, delivery, work, ctx, true, end)
            .step()
            .break_value()
            .unwrap_or(codec::Run::Complete)
    }

    pub(in crate::client::session) fn state_mut(
        &mut self,
    ) -> &mut <C as codec::Codec>::State<'d> {
        &mut self.input.1
    }
}
