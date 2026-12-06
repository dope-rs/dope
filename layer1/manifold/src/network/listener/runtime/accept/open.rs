use crate::{
    app::{env, receive},
    network::{
        conn::{
            pool::{change, recv::storage::tail},
            setup,
            slot::types::{self, Readiness},
        },
        listener::{
            self, conn, handler,
            writer::{self, phase},
        },
    },
};
use dope_core::{
    dope_sys::io::reactor::event::{Entry, Report, kind},
    driver::{
        life,
        retained::flight,
        route::{self, Identity},
        schedule,
    },
    io::event::Member,
};
use o3::depot;

type Tuning<'event, 'd, K> =
    Member<'event, 'd, Entry<flight::Complete<'d>, kind::Tuning, Result<u32, dope_core::Errno>>, K>;
use std::{ops::ControlFlow, pin};

pub(in crate::network::listener) fn tune<
    'event,
    'watch,
    'w,
    'd: 'w,
    ID,
    A,
    E,
    K: route::Selection,
>(
    root: pin::Pin<&mut listener::Listener<'watch, 'w, 'd, ID, A, E>>,
    member: Tuning<'event, 'd, K>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Result<(), Tuning<'event, 'd, K>>
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    let done = member.get();
    let this = root.project();
    let parsed = match this.owner.pool.keys.parse(done.token()) {
        Ok(key) => key,
        Err(_) => return Err(member),
    };
    let (slab, egress, mut call) = this.parts(turn);
    let tail::Table {
        slab: nodes,
        tail,
        storage,
    } = slab;
    let mut entry = match nodes.access().try_occupied(parsed.parts()) {
        Ok(entry) => entry,
        Err(_) => return Err(member),
    };
    let key = parsed.connection();
    let engine = &mut entry.get_mut().control.engine;
    let closing = engine.lifecycle.is_closing();
    let done = change::raw::tuned(&mut engine.establish, done, closing);
    if matches!(done, setup::Completion::Stale) {
        return Err(member);
    }
    let resident = tail::Slot { entry, tail };
    // SAFETY: the admitted slot and receive storage belong to this same table.
    let recv = unsafe { depot::raw::Proof::new((storage, key)) }.into();
    if matches!(done, setup::Completion::Ready) {
        finish(resident, recv, &mut call, egress, driver);
        return Ok(());
    }
    let (output, queue) = egress.lanes.bind_mut(key);
    if let setup::Completion::Failed(error) = done {
        output.fail(conn::Failure::Tuning(error));
    }
    let _ = writer::finish::<false, ID, A>(
        resident,
        recv,
        (ControlFlow::Break(true), false),
        &mut call,
        output,
        queue,
        driver,
    );
    Ok(())
}

pub(super) fn finish<'a, 'watch, 'w, 'd: 'w, ID, A>(
    mut resident: listener::Resident<'a, 'w, 'd, ID, A>,
    mut recv: listener::Receive<'a, 'w, 'd, ID, A>,
    call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, ID, A>,
    egress: &mut listener::Egress<'w, 'd, ID, A>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let key = recv.rearm.key();
    let (output, queue) = egress.lanes.bind_mut(key);
    let close = {
        let conn = &mut **resident.get_mut();
        conn.control
            .engine
            .ready_handle()
            .set_target(key.target().dispatch());
        let now = driver.driver_ref().clock().now();
        call.writer.timers.open(&conn.control, now);
        let types::Entry {
            control: source,
            state,
        } = conn;
        let conn::State { conn: app_conn, .. } = state;
        let scope = conn::Ctx {
            source: &mut *source,
            state: &mut *output,
            schedule: Some(&mut *call.writer.timers),
            writes: call.writer.writes,
            slots: call.writer.flights,
            pending: call.writer.pending.bound(key),
            queue,
            work: call.writer.turn.app(),
        };
        match A::accept(call.app.as_mut(), app_conn, scope) {
            receive::Outcome::CloseAfter => {
                source.close_after();
                false
            }
            receive::Outcome::Failed(cause) => {
                output.fail(conn::Failure::Application(cause));
                true
            }
            receive::Outcome::Continue => false,
        }
    };
    if !close {
        match recv.rearm.submit(
            &mut **resident.get_mut(),
            call.writer.flights,
            driver.context(),
        ) {
            Err(failure) => output.fail(conn::Failure::Submit(failure)),
            Ok(()) => {
                if phase::current(
                    &mut resident,
                    &mut recv,
                    call.app.as_ref(),
                    &output.send,
                    queue,
                    call.writer.pending.bound(key),
                    None,
                ) != Readiness::Due
                {
                    return;
                }
            }
        }
    }
    let _ = writer::finish::<false, ID, A>(
        resident,
        recv,
        (ControlFlow::Break(true), false),
        call,
        output,
        queue,
        driver,
    );
}
