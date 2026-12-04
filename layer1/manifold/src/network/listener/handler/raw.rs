use crate::network::listener::handler::events;
use crate::network::conn::slot::types::Readiness;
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
            writer::{self, phase},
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
        let mut fields = listener.as_mut().project();
        let listener::Owner {
            pool,
            deadlines: timers,
            writes,
        } = fields.owner;
        let pool::Connections {
            flights,
            slab,
            egress,
            runtime,
            pending,
            ..
        } = &mut **pool;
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
                let schedule = source.io().has_owner().then_some(&mut *timers);
                let scope = conn::Ctx {
                    source,
                    state: &mut *output,
                    schedule,
                    writes: &mut *writes,
                    slots: flights,
                    pending: pending.bound(key),
                    queue,
                    work: turn.reborrow().app(),
                };
                events::Wake::Activate.dispatch::<ID, A>(
                    fields.app.as_mut(),
                    app_conn,
                    scope,
                    driver.context(),
                );
            }
            phase::current::<ID, A>(
                &mut resident,
                &mut recv,
                fields.app.as_ref(),
                &output.send,
                queue,
                pending.bound(key),
                None,
            ) == Readiness::Due
        };
        if close {
            let _ = writer::finish::<false, ID, A>(
                resident,
                recv,
                ControlFlow::Break(true),
                false,
                fields.app,
                fields.accept,
                timers,
                writes,
                flights,
                output,
                queue,
                runtime,
                pending,
                turn.reborrow(),
                driver,
            );
        }
    }
    phase::flush_dirty(listener.as_mut(), turn, driver);
}
