use std::ops::ControlFlow;

use dope_core::driver::route::Identity;
use dope_net::link::egress::data;

use crate::{
    client::{
        app, close,
        session::{codec::Run, response::Effect, turns},
    },
};

impl Effect {
    pub(in crate::client::session) const fn step(self) -> ControlFlow<Run> {
        match self {
            Self::Committed => ControlFlow::Continue(()),
            Self::Close => ControlFlow::Break(Run::Close),
            Self::Yield => ControlFlow::Break(Run::Yield),
            Self::Blocked => ControlFlow::Break(Run::Blocked),
        }
    }
}

impl Run {
    pub(in crate::client::session::app) fn finish<
        'd,
        C,
        B: data::raw::Payload<'d>,
        ID: Identity,
    >(
        self,
        ctx: &mut turns::Context<'_, 'd, C, B, ID>,
    ) -> app::Resumed {
        use app::ChunkOutcome;

        let next = match self {
            Self::Close => {
                ctx.request(close::Directive::reconnect(close::Reason::Protocol));
                ChunkOutcome::ok()
            }
            Self::Yield => return app::Resumed::Paused(app::Pause::Yield),
            Self::Blocked => return app::Resumed::Paused(app::Pause::Blocked),
            Self::Failed(cause) => ChunkOutcome::failed(cause),
            Self::Complete => ChunkOutcome::ok(),
        };
        app::Resumed::Complete(next)
    }
}
