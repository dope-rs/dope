use crate::{
    app::receive,
    client::{app, conn::engine},
    network::connection::pool::pending,
};
use dope_core::driver::route::Identity;

pub(in crate::client) trait Effect<'w, 'd: 'w, ID: Identity + 'd, A>
where
    A: app::Application<'d, ID>,
{
    fn apply(
        self,
        slot: &mut engine::Slot<'w, 'd, ID, A>,
        recv: &mut engine::Receive<'_, 'd, ID, A>,
        pending: &pending::Queue<'d, ID>,
    ) -> receive::Outcome;
}

impl<'w, 'd: 'w, ID: Identity + 'd, A> Effect<'w, 'd, ID, A> for app::ChunkOutcome
where
    A: app::Application<'d, ID>,
{
    fn apply(
        self,
        slot: &mut engine::Slot<'w, 'd, ID, A>,
        _: &mut engine::Receive<'_, 'd, ID, A>,
        _: &pending::Queue<'d, ID>,
    ) -> receive::Outcome {
        match self.into_result() {
            Err(cause) => receive::Outcome::Failed(cause),
            Ok(()) if slot.state.closing.is_closing() => receive::Outcome::CloseAfter,
            Ok(()) => receive::Outcome::Continue,
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, A> Effect<'w, 'd, ID, A> for app::Resumed
where
    A: app::Application<'d, ID>,
{
    fn apply(
        self,
        slot: &mut engine::Slot<'w, 'd, ID, A>,
        recv: &mut engine::Receive<'_, 'd, ID, A>,
        pending: &pending::Queue<'d, ID>,
    ) -> receive::Outcome {
        match self {
            Self::Complete(done) => {
                <app::ChunkOutcome as Effect<'w, 'd, ID, A>>::apply(done, slot, recv, pending)
            }
            Self::Paused(pause) => {
                <app::Pause as Effect<'w, 'd, ID, A>>::apply(pause, slot, recv, pending)
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity + 'd, A> Effect<'w, 'd, ID, A> for app::Pause
where
    A: app::Application<'d, ID>,
{
    fn apply(
        self,
        slot: &mut engine::Slot<'w, 'd, ID, A>,
        recv: &mut engine::Receive<'_, 'd, ID, A>,
        pending: &pending::Queue<'d, ID>,
    ) -> receive::Outcome {
        let closing = slot.state.closing.is_closing();
        if !closing {
            if slot
                .control
                .engine
                .operations
                .recv
                .pause_app()
                .is_exhausted()
            {
                recv.rearm.remove();
            }
            if let app::Pause::Yield = self {
                slot.state.work.request_next();
                pending.bound(recv.rearm.key()).wake();
            }
        }
        if closing {
            receive::Outcome::CloseAfter
        } else {
            receive::Outcome::Continue
        }
    }
}
