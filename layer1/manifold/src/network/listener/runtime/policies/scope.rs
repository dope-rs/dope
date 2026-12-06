use crate::{
    app::receive::{Failure, Outcome},
    network::{
        conn::pool::recv::input,
        listener::{conn, handler},
        wire::{
            self,
            receive::{self, mode, scoped},
        },
    },
};
use dope_core::driver::{self, route::Identity};
use o3::buffer::resident;
use std::pin;

pub(super) fn progress<'w, 'd: 'w, ID, W, B, K, M>(
    scope: &mut conn::Ctx<'_, 'w, 'd, ID, W, B, K, M>,
    driver: &driver::Local<'d>,
) where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: dope_net::link::egress::data::raw::Payload<'d>,
    K: Copy,
    M: crate::network::conn::egress::exec::Mode,
{
    if scope.source.terminal.has_send() {
        scope.pending.wake();
    }
    if let Some(schedule) = scope.schedule.as_deref_mut() {
        schedule.progress(scope.source, driver.driver_ref().clock().now());
    }
}

pub(super) fn receive<'call, 'w: 'call, 'd: 'w, ID: Identity + 'd, A>(
    chunk: &'call mut receive::Chunk<'w, 'd, A::Wire, mode::Disabled>,
    auth: &'call resident::Budget<'d>,
    mut app: pin::Pin<&mut A>,
    state: &mut A::Conn,
    scope: &mut conn::Ctx<'_, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>,
    driver: &mut driver::Local<'d>,
) -> Result<Outcome, scoped::Pending<'call>>
where
    A: handler::Application<'w, 'd, ID>,
    A::Input: input::Mode<A::Wire, Kind = input::Scoped>,
{
    match scoped::Input::try_new(chunk, auth) {
        Ok(input) => A::receive::<
            <<<A::Wire as wire::Spec>::Receive as receive::Policy<A::Wire>>::Batch<'_>
                as Iterator>::Item,
        >(app.as_mut(), state, scope.reborrow(), input, driver),
        Err(cause) => Ok(Outcome::Failed(Failure::Input(cause))),
    }
}
