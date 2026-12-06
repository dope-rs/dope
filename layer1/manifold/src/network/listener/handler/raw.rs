use crate::network::conn::slot::types::Readiness;
use crate::network::listener::handler::events;
use dope_core::dope_sys::io::reactor::event::Report;
use std::{ops::ControlFlow, pin};

use dope_core::driver::{
    life,
    route::{self, Identity},
    schedule,
};

use crate::{
    app::env,
    network::{
        conn::{pool, slot::types},
        listener::{
            self, conn,
            handler::Application,
            runtime::{control, ingress, policies},
            writer::phase,
        },
    },
};

/// # Safety
/// The pinned listener remains installed for this driver through the call.
pub(in crate::network::listener) unsafe fn activate<'turn, 'w, 'd: 'w, ID: Identity, A, E>(
    mut listener: pin::Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
    target: route::Target<'d, ID>,
    turn: schedule::Turn<'turn, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    A: Application<'w, 'd, ID>,
    A::Input: policies::Input<A::Wire>,
    E: env::Spec<Wire = A::Wire>,
{
    ingress::resume(listener.as_mut(), target, turn.reborrow(), driver);
    if let Some(now) = control::due(listener.as_ref(), driver.context())
        && let ControlFlow::Break(wake) = control::admit_deadline(
            listener.as_mut(),
            Some(target),
            now,
            turn.reborrow(),
            driver,
        )
    {
        wake.wake();
        return;
    }
    {
        let fields = listener.as_mut().project();
        let (slab, egress, mut call) = listener::Dispatch::parts(fields, turn);
        let key = pool::Key::from_target(target);
        let Ok((mut resident, mut recv)) = slab.try_entry(key) else {
            return;
        };
        let (output, queue) = egress.lanes.bind_mut(key);
        let close = {
            {
                let types::Entry {
                    control: source,
                    state,
                } = &mut **resident.get_mut();
                let conn::State {
                    conn: app_conn,
                    admission: _,
                } = state;
                let scope = call.writer.scope(source, output, key, queue);
                events::Wake::Activate.dispatch::<ID, A>(
                    call.app.as_mut(),
                    app_conn,
                    scope,
                    driver.context(),
                );
            }
            phase::current::<ID, A>(
                &mut resident,
                &mut recv,
                call.app.as_ref(),
                &output.send,
                queue,
                call.writer.pending.bound(key),
                None,
            ) == Readiness::Due
        };
        if close {
            let _ = listener::raw::settle::<false, ID, A>(
                resident,
                recv,
                (ControlFlow::Break(true), false),
                &mut call,
                output,
                queue,
                driver,
            );
        }
    }
    phase::flush_dirty(listener.as_mut(), turn, driver);
}
