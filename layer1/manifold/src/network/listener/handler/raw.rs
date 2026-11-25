use std::{ops::ControlFlow, pin};

use dope_core::driver::{route, route::Identity, schedule};

use crate::{
    app::{dispatch, env},
    network::{
        connection::{pool, slot::types},
        listener::{
            self, conn,
            handler::Runtime,
            runtime::control,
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
    driver: &mut dispatch::raw::Context<'_, 'd, dispatch::raw::Retained>,
) where
    A: Runtime<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    <A as Runtime<'w, 'd, ID>>::resume(listener.as_mut(), target, turn.reborrow(), driver);
    if let Some(now) = control::due(listener.as_ref(), driver)
        && let ControlFlow::Break(wake) = control::admit_deadline(
            listener.as_mut(), Some(target), now, turn.reborrow(), driver,
        )
    {
        wake.wake();
        return;
    }
    {
        let mut fields = listener.as_mut().project();
        let writer::Owner { pool, deadlines, writes } = fields.owner;
        let pool::Connections { flights, slab, egress, runtime, pending, .. } = &mut **pool;
        let key = pool::Key::from_target(target);
        let Ok((mut resident, mut recv)) = slab.try_entry(key) else {
            return;
        };
        let close = {
            let (_, queue) = egress.lanes.bind_mut(key);
            {
                let types::Connection { control: source, state } = &mut **resident.get_mut();
                let conn::State { conn: app_state, admission: _, control: state } = state;
                let schedule = source.has_owner().then_some(&mut *deadlines);
                let scope = conn::Ctx {
                    source,
                    state,
                    schedule,
                    writes: &mut *writes,
                    slots: flights,
                    pending: pending.bound(key),
                    queue,
                    work: turn.reborrow().app(),
                };
                A::activate(fields.app.as_mut(), app_state, scope, driver);
            }
            phase::current::<ID, A>(
                &mut resident, &mut recv, fields.app.as_ref(),
                queue, pending.bound(key), None,
            )
        };
        if close {
            drop(writer::close(
                resident, recv, writes, fields.app, fields.accept, deadlines,
                flights, egress, runtime, pending, turn.reborrow(), driver,
            ));
        }
    }
    phase::flush_dirty(listener.as_mut(), turn, driver);
}
