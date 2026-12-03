use crate::network::conn::slot::types::Readiness;
use dope_core::dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{Entry, Item, Report, kind},
};
use std::{mem::ManuallyDrop, ops::ControlFlow, pin, task::Poll};

use dope_core::{
    driver::{
        life,
        retained::{
            accept::{Retire, Retired},
            arm, flight,
        },
        route::{self, Identity},
        schedule,
    },
    io::{
        event::{Member, net::accept},
        fd::handles,
        socket::{option, pending::Cause},
    },
};
use o3::{
    depot::{self, arena::slab, capacity},
    mem::slot,
};

use crate::{
    app::{env, receive},
    network::{
        conn::{
            egress,
            pool::{self, change, pending, recv::storage::tail},
            setup,
            slot::types,
        },
        listener::{
            self,
            conn::{self, state::Control},
            handler::{self, failures},
            runtime::accept::{Rejection, mode, peers},
            writer::{self, deadline, memory, phase, state},
        },
        wire::{self, open::Runtime as _},
    },
};

pub(in crate::network::listener) fn accept<'event, 'watch, 'w, 'd: 'w, ID, A, E>(
    mut root: pin::Pin<&mut listener::Listener<'watch, 'w, 'd, ID, A, E>>,
    done: slot::Occupied<
        'event,
        Entry<
            flight::Complete<'d>,
            kind::Accept,
            Item<Result<handles::Descriptor<'d>, accept::Failure>>,
        >,
    >,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
    A::WireFailure: failures::Policy<'w, 'd, A, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    let result = {
        let (token, flow, outcome) = Entry::accepted(done);
        let mut this = root.as_mut().project();
        let (fd, peer) = match this.accept.as_mut().project().mode {
            mode::Mode::Multishot { arm, .. } => {
                match arm.complete(token, flow) {
                    arm::Disposition::Discard => {
                        discard(this.accept.as_mut(), outcome, driver);
                        return;
                    }
                    arm::Disposition::Retiring => {
                        retiring(this.accept.as_mut(), token, flow, outcome, turn, driver);
                        return;
                    }
                    arm::Disposition::Deliver | arm::Disposition::Probe => {}
                }
                match outcome {
                    Ok(fd) => (fd, None),
                    Err(cause) => {
                        let defer = cause.can_defer(driver);
                        failed(
                            this.accept.as_mut(),
                            token,
                            cause,
                            flow,
                            defer,
                            turn,
                            driver,
                        );
                        return;
                    }
                }
            }
            mode::Mode::Oneshot(lanes) => {
                if matches!(flow, Flow::More) {
                    discard(this.accept.as_mut(), outcome, driver);
                    return;
                }
                let Some(mode::Turn {
                    ordinal,
                    lane,
                    cursor,
                }) = lanes.resolve(token.epoch())
                else {
                    discard(this.accept.as_mut(), outcome, driver);
                    return;
                };
                let retired = match lane.retire(token) {
                    Retire::Stale => {
                        discard(this.accept.as_mut(), outcome, driver);
                        return;
                    }
                    Retire::Done(retired) => retired,
                };
                *cursor = ordinal;
                match (retired, outcome) {
                    (Retired::Terminal(terminal), Ok(fd)) => match terminal.into_addr() {
                        Ok(address) => (fd, Some(address.ip())),
                        Err(cause) => {
                            this.accept.as_mut().retire();
                            <A::WireFailure as failures::Policy<'w, 'd, A, ID>>::peer(
                                this.app.as_mut(),
                                cause,
                            );
                            driver.release(fd);
                            return;
                        }
                    },
                    (Retired::Terminal(terminal), Err(cause)) => {
                        let defer = terminal.can_defer(&cause, driver);
                        failed(
                            this.accept.as_mut(),
                            token,
                            cause,
                            flow,
                            defer,
                            turn,
                            driver,
                        );
                        return;
                    }
                    (Retired::Cancelled, outcome) => {
                        retiring(this.accept.as_mut(), token, flow, outcome, turn, driver);
                        return;
                    }
                }
            }
        };
        this.accept.as_mut().retire();
        if !this.schedule.is_open() {
            driver.release(fd);
            return;
        }
        let mut accept = this.accept.as_mut();
        let seed = driver.driver_ref().random_seed();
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
        let result = 'install: {
            let tail::Table {
                slab: nodes,
                tail,
                storage,
            } = slab;
            let lease = match pending.reserve(nodes, accept.as_ref().get_ref().capacity) {
                Ok(lease) => lease,
                Err(slab::Vacancy::Full) => {
                    driver.release(fd);
                    break 'install Ok(Rejection::Unavailable);
                }
                Err(slab::Vacancy::IdentityExhausted) => {
                    driver.release(fd);
                    break 'install Ok(Rejection::IdentityExhausted);
                }
            };
            let (wire, send) = match runtime.try_open() {
                Ok(Some(opened)) => opened,
                Ok(None) => {
                    drop(lease);
                    driver.release(fd);
                    break 'install Ok(Rejection::Unavailable);
                }
                Err(error) => {
                    drop(lease);
                    driver.release(fd);
                    break 'install Err(error);
                }
            };
            let key = (**keys).bind_table(lease.key());
            let admit = match peer {
                Some(ip) => match accept.as_mut().admit(key, ip) {
                    Ok(admit) => admit,
                    Err(error) => {
                        driver.release(fd);
                        drop(lease);
                        runtime.retry(wire, send);
                        break 'install Ok(Rejection::Peer(error));
                    }
                },
                None => None,
            };
            let app_conn = match this.app.as_ref().connection(seed) {
                Ok(conn) => conn,
                Err(error) => {
                    if let Some(admit) = admit {
                        accept.as_mut().release(admit);
                    }
                    driver.release(fd);
                    drop(lease);
                    runtime.retry(wire, send);
                    break 'install Ok(Rejection::Application(error));
                }
            };
            // SAFETY: this vacancy belongs to the fixed extent used to construct writes.
            let home = unsafe { writes.home(key) };
            let state = conn::State {
                conn: app_conn,
                admission: admit,
            };
            let (output, queue) = egress.lanes.bind_mut(key);
            *output = Control {
                send: state::Send::new(home),
                failure: None,
            };
            let (setup, outcome) = match option::Tuning::try_new(
                driver.context(),
                flights,
                key.target(),
                fd.into_inner(),
                accept.as_ref().options(),
            ) {
                Ok(option::Tuning::Applied(fd)) => {
                    (setup::Setup::connected(fd), Poll::Ready(Ok(())))
                }
                Ok(option::Tuning::Pending(tune)) => (setup::Setup::tuning(tune), Poll::Pending),
                Err(rejected) => {
                    let (fd, cause) = rejected.into_parts();
                    (setup::Setup::idle(fd), Poll::Ready(Err(cause)))
                }
            };
            let entry = lease
                .stage(ManuallyDrop::new(types::Entry::new(
                    setup, wire, send, key, state,
                )))
                .publish();
            if entry.is_full() {
                accept.as_mut().pause(driver);
            }
            match outcome {
                Poll::Pending => {}
                Poll::Ready(result) => {
                    let mut resident = tail::Slot { entry, tail };
                    // SAFETY: the published slot and receive table have the same admitted domain.
                    let recv = unsafe { depot::raw::Proof::new((storage, key)) }.into();
                    match result {
                        Ok(()) => finish(
                            resident,
                            recv,
                            writes,
                            this.app.as_mut(),
                            accept,
                            timers,
                            flights,
                            egress,
                            runtime,
                            pending,
                            turn,
                            driver,
                        ),
                        Err(cause) => {
                            let conn = &mut **resident.get_mut();
                            match cause {
                                Cause::Submit(error) => {
                                    output.fail(conn::Failure::Submit(error));
                                    conn.discard();
                                }
                                Cause::Option(error) => {
                                    output.fail(conn::Failure::Option(error));
                                }
                            }
                            let _ = writer::finish::<false, ID, A>(
                                resident,
                                recv,
                                ControlFlow::Break(true),
                                false,
                                this.app.as_mut(),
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
                    }
                }
            }
            return;
        };
        if slab.available() == capacity::Count::EMPTY {
            accept.pause(driver);
        }
        result
    };
    match result {
        Ok(Rejection::IdentityExhausted) => {
            root.as_mut()
                .project()
                .accept
                .failed(listener::AcceptError::IdentityExhausted);
            root.as_mut().seal(driver);
        }
        Ok(Rejection::Application(cause)) => A::build_failed(root.project().app, cause),
        Ok(Rejection::Peer(peers::Full) | Rejection::Unavailable) => {}
        Err(error) => <A::WireFailure as failures::Policy<'w, 'd, A, ID>>::open_failed(
            root.project().app,
            error,
        ),
    }
}

fn discard<'event, 'watch, 'd, ID: Identity>(
    mut accept: pin::Pin<&mut listener::Accept<'watch, 'd, ID>>,
    outcome: Result<slot::Occupied<'event, handles::Descriptor<'d>>, accept::Failure>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) {
    if let Ok(fd) = outcome {
        driver.release(fd);
    }
    accept.as_mut().retire();
}

fn retiring<'event, 'watch, 'd, ID: Identity>(
    accept: pin::Pin<&mut listener::Accept<'watch, 'd, ID>>,
    target: route::Erased<'d, kind::Accept>,
    flow: Flow,
    outcome: Result<slot::Occupied<'event, handles::Descriptor<'d>>, accept::Failure>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) {
    match outcome {
        Err(cause) if !matches!(cause, accept::Failure::Syscall(error) if error.is_canceled()) => {
            let defer = cause.can_defer(driver);
            failed(accept, target, cause, flow, defer, turn, driver);
        }
        outcome => discard(accept, outcome, driver),
    }
}

fn failed<'watch, 'd, ID: Identity>(
    mut accept: pin::Pin<&mut listener::Accept<'watch, 'd, ID>>,
    target: route::Erased<'d, kind::Accept>,
    cause: accept::Failure,
    flow: Flow,
    defer: bool,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) {
    accept.as_mut().retire();
    let retry = if cause.is_retryable() || defer {
        true
    } else if cause.is_resource() {
        accept.as_mut().defer(turn.clock().now(), driver);
        true
    } else {
        false
    };
    if !retry {
        accept
            .as_mut()
            .failed(listener::AcceptError::Completion(cause));
    }
    driver.accept_error(target, cause, flow);
    if !retry {
        accept.as_mut().stop_accept(driver);
    }
}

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
    A::WireFailure: failures::Policy<'w, 'd, A, ID>,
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
    match done {
        setup::Completion::Stale => return Err(member),
        setup::Completion::Ready => {
            let resident = tail::Slot { entry, tail };
            // SAFETY: the admitted slot and receive storage belong to this same table.
            let recv = unsafe { depot::raw::Proof::new((storage, key)) }.into();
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
        setup::Completion::Failed(_) | setup::Completion::Cancelled => {}
    }
    let (output, queue) = egress.lanes.bind_mut(key);
    if let setup::Completion::Failed(error) = done {
        output.fail(conn::Failure::Tuning(error));
    }
    let resident = tail::Slot { entry, tail };
    // SAFETY: the admitted slot and receive storage belong to this same table.
    let recv = unsafe { depot::raw::Proof::new((storage, key)) }.into();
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

fn finish<'a, 'watch, 'w, 'd: 'w, ID, A>(
    mut resident: listener::Resident<'a, 'w, 'd, ID, A>,
    mut recv: listener::Receive<'a, 'w, 'd, ID, A>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    mut app: pin::Pin<&mut A>,
    accept: pin::Pin<&mut listener::Accept<'watch, 'd, ID>>,
    timers: &mut deadline::Schedule<'d, ID>,
    flights: &flight::raw::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd,
        ID,
        listener::Payload<A::Egress>,
        A::EgressTag,
        { listener::IOV_CAP },
        listener::Reserve<A::EgressMode>,
        Control<'d, A::Egress, A::EgressTag>,
    >,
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
        timers.open(&mut conn.control, now);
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
    if close {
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
        return;
    }
    if let Err(failure) = recv
        .rearm
        .submit(&mut **resident.get_mut(), flights, driver.context())
    {
        output.fail(conn::Failure::Submit(failure));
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
        return;
    }
    let close = {
        phase::current(
            &mut resident,
            &mut recv,
            app.as_ref(),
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
}
