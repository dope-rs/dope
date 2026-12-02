use std::{ops::ControlFlow, pin};

use dope_core::driver::{self, route, route::Identity, schedule};

use crate::{
    app::{env, receive::ingress::Ingress},
    network::{
        connection::{pool, pool::recv::input, slot::types},
        listener::{
            self, conn,
            runtime::{control, policy},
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
    driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
) where
    A: super::Application<'w, 'd, ID>,
    A::Input: policy::Input<A::Wire>,
    E: env::Spec<Wire = A::Wire>,
{
    <listener::Listener<'_, 'w, 'd, ID, A, E> as Ingress<
        'd,
        ID,
        (<A::Input as input::Mode<A::Wire>>::Kind, ()),
    >>::resume(listener.as_mut(), target, turn.reborrow(), driver);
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
        let writer::Owner {
            pool,
            deadlines,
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
                let types::Connection {
                    control: source,
                    state,
                } = &mut **resident.get_mut();
                let conn::State {
                    conn: app_state,
                    admission: _,
                } = state;
                let schedule = source.has_owner().then_some(&mut *deadlines);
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
                A::activate(fields.app.as_mut(), app_state, scope, driver.context());
            }
            phase::current::<ID, A>(
                &mut resident,
                &mut recv,
                fields.app.as_ref(),
                &output.send,
                queue,
                pending.bound(key),
                None,
            )
        };
        if close {
            writer::finish::<false, ID, A>(
                resident,
                recv,
                std::ops::ControlFlow::Break(true),
                false,
                fields.app,
                fields.accept,
                deadlines,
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
