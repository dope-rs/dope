use crate::network::listener::conn::deadline::Kind;
use crate::network::listener::sealed;
use dope_core::dope_sys::io::reactor::event::Report;
use std::{ops::ControlFlow, pin};

use dope_core::driver::{
    self, life, route, schedule,
    schedule::{clock, ready},
};

use crate::network::{
    conn::{
        Cause,
        pool::{self, recv::storage},
        setup::Native as _,
        slot::types::Access as _,
    },
    listener::{
        self, conn,
        handler::{self, Application},
        writer::{phase, timers::Event},
    },
};

pub(in crate::network::listener) fn sweep<
    'watch,
    'w,
    'd: 'w,
    const SEAL: bool,
    P: listener::Spec<'w, 'd>,
>(
    mut root: pin::Pin<&mut listener::Listener<'watch, 'w, 'd, P>>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) {
    let schedule = root.as_ref().project_ref().schedule;
    let active = if SEAL {
        schedule.is_sealing()
    } else {
        schedule.is_closing()
    };
    if !active {
        return;
    }
    loop {
        let Some(permit) = turn.reborrow().maint().lease() else {
            return;
        };
        let this = root.as_mut().project();
        let capacity = this.owner.pool.slab.capacity();
        let index = if SEAL {
            this.schedule.take_seal(capacity)
        } else {
            this.schedule.take_close(capacity)
        };
        let Some(index) = index else {
            break;
        };
        let (slab, egress, mut call) = listener::Dispatch::parts(this, turn);
        let _ = permit.into_parts();
        let Some((mut resident, mut recv)) = storage::Row::at(slab, index) else {
            continue;
        };
        let key = recv.rearm.key();
        let (output, queue) = egress.lanes.bind_mut(key);
        if SEAL {
            let ((_, (_, fields)), _) = resident.get_mut();
            fields.close_after(Cause::Drain);
            if !phase::is_due(&mut resident, &mut recv, &call, &output.send, queue, None) {
                continue;
            }
        }
        let _ = sealed::finish::<false, P::Id, P::App>(
            resident,
            recv,
            (true, false),
            &mut call,
            output,
            queue,
            driver,
        );
    }
}

pub(in crate::network::listener) fn expire<'watch, 'w, 'd: 'w, P: listener::Spec<'w, 'd>>(
    mut root: pin::Pin<&mut listener::Listener<'watch, 'w, 'd, P>>,
    now: clock::Moment<'d>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) {
    loop {
        let Some(permit) = turn.reborrow().maint().lease() else {
            break;
        };
        let Some(event) = root.as_mut().project().owner.deadlines.pop(now) else {
            break;
        };
        let _ = permit.into_parts();
        if let Event::Expired(key, kind) = event {
            expired(root.as_mut(), key, kind, now, turn.reborrow(), driver);
        }
    }
}

fn expired<'watch, 'w, 'd: 'w, P: listener::Spec<'w, 'd>>(
    root: pin::Pin<&mut listener::Listener<'watch, 'w, 'd, P>>,
    key: pool::Parsed<'d, P::Id>,
    kind: Kind,
    now: clock::Moment<'d>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) {
    let this = root.project();
    let (slab, egress, mut call) = listener::Dispatch::parts(this, turn);
    let Ok((mut resident, recv)) = slab.try_entry(key) else {
        return;
    };
    let key = recv.rearm.key();
    let (output, queue) = egress.lanes.bind_mut(key);
    let step = 'action: {
        let (source, (app_conn, _)) = resident.get_mut();
        match kind {
            Kind::Inbound | Kind::Send | Kind::Drain => {
                output.fail(conn::Failure::Timeout(kind));
                source.discard(Cause::Timeout);
                ControlFlow::Break(true)
            }
            Kind::Absolute => {
                let Some(drain) = call.writer.timers.drain() else {
                    output.fail(conn::Failure::Timeout(kind));
                    source.discard(Cause::Timeout);
                    break 'action ControlFlow::Break(true);
                };
                let mut scope = call.writer.scope(source, output, key, queue);
                if let Some(schedule) = scope.schedule.as_deref_mut() {
                    schedule.ensure_drain(scope.egress.native.source, now, drain);
                }
                match P::App::drain(call.app.as_mut(), app_conn, scope, driver.context()) {
                    handler::Drain::Pending => ControlFlow::Continue(None),
                    handler::Drain::Complete => {
                        let (_, (_, fields)) = source;
                        fields.close_after(Cause::Drain);
                        ControlFlow::Continue(None)
                    }
                    handler::Drain::Discard => {
                        output.fail(conn::Failure::Timeout(kind));
                        source.discard(Cause::Timeout);
                        ControlFlow::Break(true)
                    }
                }
            }
            Kind::Application => {
                let mut scope = call.writer.scope(source, output, key, queue);
                match P::App::timeout(
                    call.app.as_mut(),
                    app_conn,
                    scope.reborrow(),
                    driver.context(),
                ) {
                    handler::Timeout::Discard => {
                        scope.egress.native.state.fail(conn::Failure::Timeout(kind));
                        scope.egress.native.source.discard(Cause::Timeout);
                        ControlFlow::Break(true)
                    }
                    handler::Timeout::CloseAfter => {
                        let (_, (_, fields)) = scope.egress.native.source;
                        fields.end_discard();
                        fields.close_after(Cause::Timeout);
                        ControlFlow::Continue(None)
                    }
                    handler::Timeout::Continue(update) => match scope.schedule {
                        Some(schedule) => {
                            match schedule.apply(scope.egress.native.source, update, now) {
                                Ok(()) => ControlFlow::Continue(None),
                                Err(cause) => {
                                    scope
                                        .egress
                                        .native
                                        .state
                                        .fail(conn::Failure::Deadline(cause));
                                    scope.egress.native.source.discard(Cause::Timeout);
                                    ControlFlow::Break(true)
                                }
                            }
                        }
                        None => ControlFlow::Continue(None),
                    },
                }
            }
        }
    };
    let _ = sealed::settle::<false, P::Id, P::App>(
        resident,
        recv,
        (step, false),
        &mut call,
        output,
        queue,
        driver,
    );
}

pub(in crate::network::listener) fn due<'watch, 'w, 'd: 'w, P: listener::Spec<'w, 'd>>(
    root: pin::Pin<&listener::Listener<'watch, 'w, 'd, P>>,
    driver: &driver::Local<'d>,
) -> Option<clock::Moment<'d>> {
    let now = driver.driver_ref().clock().now();
    root.project_ref()
        .owner
        .deadlines
        .earliest()
        .is_some_and(|at| at <= now)
        .then_some(now)
}

pub(in crate::network::listener) fn admit_deadline<
    'watch,
    'w,
    'd: 'w,
    P: listener::Spec<'w, 'd>,
>(
    mut root: pin::Pin<&mut listener::Listener<'watch, 'w, 'd, P>>,
    target: Option<route::Target<'d, P::Id>>,
    now: clock::Moment<'d>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) -> ControlFlow<ready::Target<'d>> {
    let Some(target) = target else {
        return ControlFlow::Continue(());
    };
    let key = pool::Parsed::from_target(target);
    {
        let listener::Owner {
            pool,
            deadlines: timers,
            ..
        } = root.as_mut().project().owner;
        let Ok(mut entry) = pool.slab.access().try_occupied(key.parts()) else {
            return ControlFlow::Continue(());
        };
        if !timers.is_due(&entry.get_mut().0, now) {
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
        let (source, _) = entry.get_mut();
        if timers.is_due(source, now) {
            return ControlFlow::Break(source.0.wake_target());
        }
    }
    ControlFlow::Continue(())
}
