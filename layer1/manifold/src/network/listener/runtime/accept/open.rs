use crate::network::conn::Cause;
use crate::{
    app::{env, receive},
    network::{
        conn::{setup, slot::types},
        listener::{self, conn, handler, native},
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
    A: handler::Application<'w, 'd, ID, Native = native::Fixed>,
    E: env::Spec<Wire = A::Wire>,
    A::Peer: handler::For<listener::Socket<E>>,
{
    let done = member.get();
    let this = root.project();
    let keys = this.owner.pool.keys;
    let parsed = match keys.parse(done.token()) {
        Ok(key) => key,
        Err(_) => return Err(member),
    };
    let (slab, egress, mut call) = listener::Dispatch::parts(this, turn);
    let mut row = match slab.try_row(parsed.connection()) {
        Ok(row) => row,
        Err(_) => return Err(member),
    };
    let engine = &mut row.get_mut().control.engine;
    let closing = engine.lifecycle.is_closing();
    let done = setup::raw::tuned(&mut engine.establish, done, closing);
    if matches!(done, setup::Completion::Stale) {
        return Err(member);
    }
    let (resident, recv) = row.select(keys);
    let key = recv.rearm.key();
    let (output, queue) = egress.lanes.bind_mut(key);
    if matches!(done, setup::Completion::Ready) {
        resident
            .get()
            .control
            .engine
            .establish
            .ready_handle()
            .set_target(key.target().dispatch());
        finish(resident, recv, &mut call, output, queue, driver);
        return Ok(());
    }
    if let setup::Completion::Failed(error) = done {
        output.fail(conn::Failure::Tuning(error));
    }
    let _ = listener::raw::finish::<false, ID, A>(
        resident,
        recv,
        (true, false),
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
    call: &mut listener::Dispatch<'_, 'watch, 'w, 'd, ID, A, impl listener::Capture>,
    output: &mut conn::Control<'d, A::Egress, A::EgressTag>,
    queue: listener::Queue<'_, 'd, A::Egress, A::EgressTag, A::EgressMode>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
{
    let key = recv.rearm.key();
    let step = 'accept: {
        let conn = &mut **resident.get_mut();
        let now = driver.driver_ref().clock().now();
        call.writer.timers.open(&conn.control, now);
        let types::Entry {
            control: source,
            state,
        } = conn;
        let conn::State { conn: app_conn, .. } = state;
        let scope = conn::Ctx {
            schedule: Some(&mut *call.writer.timers),
            egress: conn::Egress {
                native: conn::NativeEgress {
                    source: &mut *source,
                    state: &mut *output,
                    slots: call.writer.flights,
                    pending: call.writer.pending.bound(key),
                },
                writes: call.writer.writes,
                queue,
            },
            work: call.writer.turn.app(),
        };
        match A::accept(call.app.as_mut(), app_conn, scope) {
            receive::Outcome::CloseAfter => {
                source.close_after(Cause::Handler);
            }
            receive::Outcome::Failed(cause) => {
                output.fail(conn::Failure::Application(cause));
                break 'accept ControlFlow::Break(true);
            }
            receive::Outcome::Continue => {}
        }
        match recv
            .rearm
            .submit(conn, call.writer.flights, driver.context())
        {
            Ok(()) => ControlFlow::Continue(None),
            Err(failure) => {
                output.fail(conn::Failure::Submit(failure));
                ControlFlow::Break(true)
            }
        }
    };
    let _ = listener::raw::settle::<false, ID, A>(
        resident,
        recv,
        (step, false),
        call,
        output,
        queue,
        driver,
    );
}
