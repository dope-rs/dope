use crate::{
    app::{env, receive},
    network::{
        conn::{
            pool::{self, change, pending, recv::storage::tail},
            setup,
            slot::types::{self, Readiness},
        },
        listener::{
            self, conn, handler,
            writer::{self, memory, phase, timers},
        },
        wire,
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
    member: Member<
        'event,
        'd,
        Entry<flight::Complete<'d>, kind::Tuning, Result<u32, dope_core::Errno>>,
        K,
    >,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> Result<
    (),
    Member<'event, 'd, Entry<flight::Complete<'d>, kind::Tuning, Result<u32, dope_core::Errno>>, K>,
>
where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    let done = member.get();
    let mut this = root.project();
    let listener::Owner {
        pool,
        writes,
        deadlines: timers,
    } = this.owner;
    let pool::Connections {
        keys,
        flights,
        slab,
        egress,
        runtime,
        pending,
    } = &mut **pool;
    let parsed = match keys.parse(done.token()) {
        Ok(key) => key,
        Err(_) => return Err(member),
    };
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
        finish(
            resident,
            recv,
            writes,
            this.app.as_mut(),
            this.accept,
            timers,
            flights,
            egress,
            runtime,
            pending,
            turn,
            driver,
        );
        return Ok(());
    }
    let (output, queue) = egress.lanes.bind_mut(key);
    if let setup::Completion::Failed(error) = done {
        output.fail(conn::Failure::Tuning(error));
    }
    let _ = writer::finish::<false, ID, A>(
        resident,
        recv,
        ControlFlow::Break(true),
        false,
        this.app.as_mut(),
        this.accept,
        timers,
        writes,
        flights,
        output,
        queue,
        runtime,
        pending,
        turn,
        driver,
    );
    Ok(())
}

pub(super) fn finish<'a, 'watch, 'w, 'd: 'w, ID, A>(
    mut resident: listener::Resident<'a, 'w, 'd, ID, A>,
    mut recv: listener::Receive<'a, 'w, 'd, ID, A>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    mut app: pin::Pin<&mut A>,
    accept: pin::Pin<&mut listener::Accept<'watch, 'd, ID>>,
    timers: &mut timers::Schedule<'d, ID>,
    flights: &flight::raw::Slots<'d, ID>,
    egress: &mut listener::Egress<'w, 'd, ID, A>,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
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
        timers.open(conn.control.key(), now);
        let types::Entry {
            control: source,
            state,
        } = conn;
        let conn::State { conn: app_conn, .. } = state;
        let scope = conn::Ctx {
            source: &mut *source,
            state: &mut *output,
            schedule: Some(&mut *timers),
            writes: &mut *writes,
            slots: flights,
            pending: pending.bound(key),
            queue,
            work: turn.reborrow().app(),
        };
        match A::accept(app.as_mut(), app_conn, scope) {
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
        match recv
            .rearm
            .submit(&mut **resident.get_mut(), flights, driver.context())
        {
            Err(failure) => output.fail(conn::Failure::Submit(failure)),
            Ok(()) => {
                if phase::current(
                    &mut resident,
                    &mut recv,
                    app.as_ref(),
                    &output.send,
                    queue,
                    pending.bound(key),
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
        ControlFlow::Break(true),
        false,
        app,
        accept,
        timers,
        writes,
        flights,
        output,
        queue,
        runtime,
        pending,
        turn,
        driver,
    );
}
