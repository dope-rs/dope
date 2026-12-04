use crate::{
    app::receive::{Failure, Outcome},
    network::{
        conn::{
            pool::{pending, recv::input},
            slot::types,
        },
        listener::{
            self, conn, handler,
            writer::{memory, timers},
        },
        wire::{
            self,
            receive::{self, mode, scoped},
        },
    },
};
use dope_core::driver::{self, retained::flight, route::Identity, schedule::app};
use o3::buffer::resident;
use std::pin;

pub(super) fn open<'a, 'w: 'a, 'd: 'w, ID: Identity + 'd, A>(
    source: &'a mut types::Control<'w, 'd, ID, A::Wire>,
    state: &'a mut conn::Control<'d, A::Egress, A::EgressTag>,
    timers: &'a mut timers::Schedule<'d, ID>,
    writes: &'a mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    slots: &'a flight::raw::Slots<'d, ID>,
    pending: pending::Handle<'a, 'd, ID>,
    queue: listener::Queue<'a, 'd, A::Egress, A::EgressTag, A::EgressMode>,
    work: app::Work<'a, 'd>,
    driver: &driver::Local<'d>,
) -> conn::Ctx<'a, 'w, 'd, ID, A::Wire, A::Egress, A::EgressTag, A::EgressMode>
where
    A: handler::Application<'w, 'd, ID>,
{
    let mut schedule = source.io().has_owner().then_some(timers);
    if source.terminal.has_send() {
        pending.wake();
    }
    if let Some(schedule) = schedule.as_deref_mut() {
        schedule.progress(source.key(), driver.driver_ref().clock().now());
    }
    conn::Ctx {
        source,
        state,
        schedule,
        writes,
        slots,
        pending,
        queue,
        work,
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
