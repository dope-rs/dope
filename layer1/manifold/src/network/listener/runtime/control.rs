use crate::network::conn::slot::types::Readiness;
use crate::network::listener::conn::deadline::Kind;
use crate::network::wire::{
    self,
    receive::{Policy, reserve},
};
use dope_core::dope_sys::io::reactor::event::Report;
use std::{ops::ControlFlow, pin};

use dope_core::driver::{
    self, life,
    route::{self, Identity},
    schedule,
    schedule::{clock, ready},
};

use crate::{
    app::env,
    network::{
        conn::{
            pool::{
                self,
                recv::{input, storage::tail},
            },
            slot::types,
        },
        listener::{
            self, conn, handler,
            writer::{self, phase, timers::Event},
        },
    },
};

pub(in crate::network::listener) fn admit<'watch, 'w, 'd: 'w, ID, A, E>(
    mut root: pin::Pin<&mut listener::Listener<'watch, 'w, 'd, ID, A, E>>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    if !root.as_ref().project_ref().schedule.is_sealing() {
        return;
    }
    loop {
        let Some(permit) = turn.reborrow().maint().lease() else {
            return;
        };
        let mut this = root.as_mut().project();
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
        let Some(index) = this.schedule.take_seal(slab.capacity()) else {
            break;
        };
        let _ = permit.into_parts();
        let Some((mut resident, mut recv)) = tail::Slot::at::<
            <<<A::Wire as wire::Spec>::Receive as Policy<A::Wire>>::Reserve as reserve::Kind<
                A::Wire,
            >>::Store<<A::Input as input::Mode<A::Wire>>::Storage>,
            _,
        >(slab, **keys, index) else {
            continue;
        };
        let key = recv.rearm.key();
        resident.get_mut().close_after();
        let (output, queue) = egress.lanes.bind_mut(key);
        let close = {
            phase::current(
                &mut resident,
                &mut recv,
                this.app.as_ref(),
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
                this.app.as_mut(),
                this.accept,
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
}

pub(in crate::network::listener) fn shutdown<'watch, 'w, 'd: 'w, ID, A, E>(
    mut root: pin::Pin<&mut listener::Listener<'watch, 'w, 'd, ID, A, E>>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    if !root.as_ref().project_ref().schedule.is_closing() {
        return;
    }
    loop {
        let Some(permit) = turn.reborrow().maint().lease() else {
            return;
        };
        let mut this = root.as_mut().project();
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
        let Some(index) = this.schedule.take_close(slab.capacity()) else {
            break;
        };
        let _ = permit.into_parts();
        let Some((resident, recv)) = tail::Slot::at::<
            <<<A::Wire as wire::Spec>::Receive as Policy<A::Wire>>::Reserve as reserve::Kind<
                A::Wire,
            >>::Store<<A::Input as input::Mode<A::Wire>>::Storage>,
            _,
        >(slab, **keys, index) else {
            continue;
        };
        let (output, queue) = egress.lanes.bind_mut(recv.rearm.key());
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
            turn.reborrow(),
            driver,
        );
    }
}

pub(in crate::network::listener) fn expire<'watch, 'w, 'd: 'w, ID, A, E>(
    mut root: pin::Pin<&mut listener::Listener<'watch, 'w, 'd, ID, A, E>>,
    now: clock::Moment<'d>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    loop {
        let Some(permit) = turn.reborrow().maint().lease() else {
            break;
        };
        let Some(event) = root.as_mut().project().owner.deadlines.roots.pop(now) else {
            break;
        };
        let _ = permit.into_parts();
        if let Event::Expired(key, kind) = event {
            expired(root.as_mut(), key, kind, now, turn.reborrow(), driver);
        }
    }
}

fn expired<'watch, 'w, 'd: 'w, ID, A, E>(
    root: pin::Pin<&mut listener::Listener<'watch, 'w, 'd, ID, A, E>>,
    key: pool::Key<'d, ID>,
    kind: Kind,
    now: clock::Moment<'d>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    let mut this = root.project();
    let listener::Owner {
        pool,
        writes,
        deadlines: timers,
    } = this.owner;
    let pool::Connections {
        flights,
        slab,
        egress,
        runtime,
        pending,
        ..
    } = &mut **pool;
    let Ok((mut resident, mut recv)) = slab.try_entry(key) else {
        return;
    };
    let (output, queue) = egress.lanes.bind_mut(key);
    let discard = 'action: {
        let conn = &mut **resident.get_mut();
        match kind {
            Kind::Inbound | Kind::Send | Kind::Drain => {
                output.fail(conn::Failure::Timeout(kind));
                conn.discard();
                true
            }
            Kind::Absolute => {
                let Some(drain) = timers.drain() else {
                    output.fail(conn::Failure::Timeout(kind));
                    conn.discard();
                    break 'action true;
                };
                let types::Entry {
                    control: source,
                    state,
                } = conn;
                let conn::State { conn: app_conn, .. } = state;
                let mut schedule = source.io().has_owner().then_some(&mut *timers);
                if let Some(schedule) = schedule.as_deref_mut() {
                    schedule.ensure(source.key(), Kind::Drain, now, drain);
                }
                let scope = conn::Ctx {
                    source: &mut *source,
                    state: &mut *output,
                    schedule: schedule.as_deref_mut(),
                    writes: &mut *writes,
                    slots: flights,
                    pending: pending.bound(key),
                    queue,
                    work: turn.reborrow().app(),
                };
                match A::drain(this.app.as_mut(), app_conn, scope, driver.context()) {
                    handler::Drain::Pending => false,
                    handler::Drain::Complete => {
                        source.close_after();
                        false
                    }
                    handler::Drain::Discard => {
                        output.fail(conn::Failure::Timeout(kind));
                        source.discard();
                        true
                    }
                }
            }
            Kind::Application => {
                let types::Entry {
                    control: source,
                    state,
                } = conn;
                let conn::State { conn: app_conn, .. } = state;
                let mut schedule = source.io().has_owner().then_some(&mut *timers);
                let scope = conn::Ctx {
                    source: &mut *source,
                    state: &mut *output,
                    schedule: schedule.as_deref_mut(),
                    writes: &mut *writes,
                    slots: flights,
                    pending: pending.bound(key),
                    queue,
                    work: turn.reborrow().app(),
                };
                match A::timeout(this.app.as_mut(), app_conn, scope, driver.context()) {
                    handler::Timeout::Discard => {
                        output.fail(conn::Failure::Timeout(kind));
                        source.discard();
                        true
                    }
                    handler::Timeout::CloseAfter => {
                        source.end_discard();
                        source.close_after();
                        false
                    }
                    handler::Timeout::Continue(update) => match schedule {
                        Some(schedule) => match schedule.apply(source.key(), update, now) {
                            Ok(()) => false,
                            Err(cause) => {
                                output.fail(conn::Failure::Deadline(cause));
                                source.discard();
                                true
                            }
                        },
                        None => false,
                    },
                }
            }
        }
    };
    let close = if discard {
        true
    } else {
        phase::current(
            &mut resident,
            &mut recv,
            this.app.as_ref(),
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
    }
}

pub(in crate::network::listener) fn due<'watch, 'w, 'd: 'w, ID: Identity + 'd, A, E>(
    root: pin::Pin<&listener::Listener<'watch, 'w, 'd, ID, A, E>>,
    driver: &driver::Local<'d>,
) -> Option<clock::Moment<'d>>
where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    let now = driver.driver_ref().clock().now();
    root.project_ref()
        .owner
        .deadlines
        .roots
        .earliest()
        .is_some_and(|at| at <= now)
        .then_some(now)
}

pub(in crate::network::listener) fn admit_deadline<'watch, 'w, 'd: 'w, ID: Identity + 'd, A, E>(
    mut root: pin::Pin<&mut listener::Listener<'watch, 'w, 'd, ID, A, E>>,
    target: Option<route::Target<'d, ID>>,
    now: clock::Moment<'d>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> ControlFlow<ready::Target<'d>>
where
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    let Some(target) = target else {
        return ControlFlow::Continue(());
    };
    let key = pool::Key::from_target(target);
    {
        let listener::Owner {
            pool,
            deadlines: timers,
            ..
        } = root.as_mut().project().owner;
        let Ok(mut entry) = pool.slab.access().try_occupied(key.parts()) else {
            return ControlFlow::Continue(());
        };
        if !timers.roots.is_due(entry.get_mut().control.key(), now) {
            return ControlFlow::Continue(());
        }
    }
    expire(root.as_mut(), now, turn, driver);
    let listener::Owner {
        pool,
        deadlines: timers,
        ..
    } = root.project().owner;
    if let Ok(mut entry) = pool.slab.access().try_occupied(key.parts()) {
        let conn = &mut **entry.get_mut();
        if timers.roots.is_due(conn.control.key(), now) {
            return ControlFlow::Break(conn.io().wake_target());
        }
    }
    ControlFlow::Continue(())
}
