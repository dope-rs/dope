use std::{mem::ManuallyDrop, pin, task::Poll};

use dope_core::{
    driver::{self, retained::flight, route::Identity, schedule},
    io::{event::net::{accept, tuning}, socket::{option, pending as socket_pending}},
};
use o3::{depot::{arena::slab, capacity, raw::Proof}};

use crate::{
    app::{env, receive},
    network::{
        connection::{
            egress,
            pool::{self, pending, recv::storage::tail},
            setup,
            slot::types,
        },
        listener::{
            self, conn,
            handler::{self, failures},
            runtime::accept::{Incoming, Rejection, peers},
            writer::{self, deadline, memory, phase, state},
        },
        wire::{self, open::Runtime as _},
    },
};

pub(in crate::network::listener) fn accept<'watch, 'w, 'd: 'w, ID, A, E>(
    mut root: pin::Pin<&mut listener::Listener<'watch, 'w, 'd, ID, A, E>>,
    done: accept::Completion<'d>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Context<'_, 'd>,
) where
    ID: Identity + 'd,
    A: handler::Application<'d, ID>,
    A::WireFailure: failures::Policy<'w, 'd, A, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    let result = {
        let mut this = root.as_mut().project();
        let incoming = this.accept.as_mut().complete(done, driver);
        this.accept.as_mut().retire();
        let (fd, peer) = match incoming {
            Incoming::Accepted(fd, ip) => (fd, ip),
            Incoming::Invalid(fd, cause) => {
                <A::WireFailure as failures::Policy<'w, 'd, A, ID>>::peer(
                    this.app.as_mut(), cause,
                );
                fd.close(driver);
                return;
            }
            Incoming::Failed { target, cause, flow, defer } => {
                let retry = if cause.is_retryable() || defer {
                    true
                } else if cause.is_resource() {
                    this.accept.as_mut().defer(turn.clock().now(), driver);
                    true
                } else {
                    false
                };
                if !retry {
                    this.accept.as_mut().failed(listener::AcceptError::Completion(cause));
                }
                driver.accept_error(target, cause, flow);
                if !retry {
                    this.accept.as_mut().stop_accept(driver);
                }
                return;
            }
            Incoming::Rejected => return,
        };
        if !this.schedule.is_open() {
            fd.close(driver);
            return;
        }
        let mut accept = this.accept.as_mut();
        let seed = driver.driver_ref().random_seed();
        let writer::Owner { pool, writes, deadlines } = this.owner;
        let pool::Connections { keys, flights, slab, egress, runtime, pending } = &mut **pool;
        let result = 'install: {
            let tail::Table { slab: nodes, tail, storage } = slab;
            let lease = match pending.reserve(nodes, accept.as_ref().get_ref().capacity) {
                Ok(lease) => lease,
                Err(slab::Vacancy::Full) => {
                    fd.close(driver);
                    break 'install Ok(Rejection::Unavailable);
                }
                Err(slab::Vacancy::IdentityExhausted) => {
                    fd.close(driver);
                    break 'install Ok(Rejection::IdentityExhausted);
                }
            };
            let (wire, send) = match runtime.try_open() {
                Ok(Some(opened)) => opened,
                Ok(None) => {
                    drop(lease);
                    fd.close(driver);
                    break 'install Ok(Rejection::Unavailable);
                }
                Err(error) => {
                    drop(lease);
                    fd.close(driver);
                    break 'install Err(error);
                }
            };
            let key = (**keys).bind_table(lease.key());
            let admit = match peer {
                Some(ip) => match accept.as_mut().admit(key, ip) {
                    Ok(admit) => admit,
                    Err(error) => {
                        fd.close(driver);
                        drop(lease);
                        runtime.retry(wire, send);
                        break 'install Ok(Rejection::Peer(error));
                    }
                },
                None => None,
            };
            let app_state = match this.app.as_ref().connection(seed) {
                Ok(conn) => conn,
                Err(error) => {
                    if let Some(admit) = admit {
                        accept.as_mut().release(admit);
                    }
                    fd.close(driver);
                    drop(lease);
                    runtime.retry(wire, send);
                    break 'install Ok(Rejection::Application(error));
                }
            };
            // SAFETY: this vacancy belongs to the fixed extent used to construct writes.
            let home = unsafe { writes.home(key) };
            let state = conn::State {
                conn: app_state,
                admission: admit,
                control: conn::state::Control {
                    send: state::Send::new(home),
                    failure: None,
                },
            };
            let (setup, outcome) = match option::Tuning::try_new(
                &mut driver.reborrow(), flights, key.target(), fd, accept.as_ref().options(),
            ) {
                Ok(option::Tuning::Applied(fd)) => (setup::Setup::Done(fd), Poll::Ready(Ok(()))),
                Ok(option::Tuning::Pending(tune)) => (
                    setup::Setup::Tuning(tune, setup::Intent::Live), Poll::Pending,
                ),
                Err(rejected) => {
                    let (fd, cause) = rejected.into_parts();
                    (setup::Setup::Idle(fd), Poll::Ready(Err(cause)))
                }
            };
            let entry = lease.stage(ManuallyDrop::new(types::Connection {
                control: types::Control::new(setup, wire, send, key),
                state,
            })).publish();
            if entry.is_full() {
                accept.as_mut().pause(driver);
            }
            match outcome {
                Poll::Pending => {}
                Poll::Ready(result) => {
                    let mut resident = tail::Slot { entry, tail };
                    // SAFETY: the published slot and receive table have the same admitted domain.
                    let recv = unsafe { Proof::new((storage, key)) }.into();
                    match result {
                        Ok(()) => finish(
                            resident, recv, writes, this.app.as_mut(), accept,
                            deadlines, flights, egress, runtime, pending, turn, driver,
                        ),
                        Err(cause) => {
                            let connection = &mut **resident.get_mut();
                            match cause {
                                socket_pending::Cause::Submit(error) => {
                                    connection.state.control.fail(conn::Failure::Submit(error));
                                    connection.discard();
                                }
                                socket_pending::Cause::Option(error) => {
                                    connection.state.control.fail(conn::Failure::Option(error));
                                }
                            }
                            drop(writer::close(
                                resident, recv, writes, this.app.as_mut(), accept,
                                deadlines, flights, egress, runtime, pending, turn, driver,
                            ));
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
            root.as_mut().project().accept.failed(listener::AcceptError::IdentityExhausted);
            root.as_mut().seal(driver);
        }
        Ok(Rejection::Application(cause)) => A::build_failed(root.project().app, cause),
        Ok(Rejection::Peer(peers::Full) | Rejection::Unavailable) => {}
        Err(error) => <A::WireFailure as failures::Policy<'w, 'd, A, ID>>::open_failed(
            root.project().app, error,
        ),
    }
}

pub(in crate::network::listener) fn tune<'watch, 'w, 'd: 'w, ID, A, E>(
    root: pin::Pin<&mut listener::Listener<'watch, 'w, 'd, ID, A, E>>,
    done: tuning::Completion<'d>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Context<'_, 'd>,
) -> Result<(), tuning::Completion<'d>>
where
    ID: Identity + 'd,
    A: handler::Application<'d, ID>,
    A::WireFailure: failures::Policy<'w, 'd, A, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    let mut this = root.project();
    let writer::Owner { pool, writes, deadlines } = this.owner;
    let pool::Connections { keys, flights, slab, egress, runtime, pending } = &mut **pool;
    let parsed = match keys.parse(done.token()) {
        Ok(key) => key,
        Err(_) => return Err(done),
    };
    let tail::Table { slab: nodes, tail, storage } = slab;
    let mut entry = match nodes.access().try_occupied(parsed.parts()) {
        Ok(entry) => entry,
        Err(_) => return Err(done),
    };
    let key = parsed.connection();
    match entry.get_mut().control.engine.tuned(done) {
        setup::Completion::Stale(done) => return Err(done),
        setup::Completion::Ready => {
            let resident = tail::Slot { entry, tail };
            // SAFETY: the admitted slot and receive storage belong to this same table.
            let recv = unsafe { Proof::new((storage, key)) }.into();
            finish(
                resident, recv, writes, this.app.as_mut(), this.accept,
                deadlines, flights, egress, runtime, pending, turn, driver,
            );
            return Ok(());
        }
        setup::Completion::Failed(error) => {
            entry.get_mut().state.control.fail(conn::Failure::Tuning(error));
        }
        setup::Completion::Cancelled => {}
    }
    let resident = tail::Slot { entry, tail };
    // SAFETY: the admitted slot and receive storage belong to this same table.
    let recv = unsafe { Proof::new((storage, key)) }.into();
    drop(writer::close(
        resident, recv, writes, this.app.as_mut(), this.accept,
        deadlines, flights, egress, runtime, pending, turn, driver,
    ));
    Ok(())
}

fn finish<'a, 'watch, 'w, 'd: 'w, ID, A>(
    mut resident: writer::Resident<'a, 'w, 'd, ID, A>,
    mut recv: writer::Receive<'a, 'd, ID, A>,
    writes: &mut memory::Arena<'d, ID, A::Egress, A::EgressTag>,
    mut app: pin::Pin<&mut A>,
    accept: pin::Pin<&mut listener::Accept<'watch, 'd, ID>>,
    deadlines: &mut deadline::Schedule<'d, ID>,
    flights: &flight::Slots<'d, ID>,
    egress: &mut egress::Storage<
        'd, ID, writer::Payload<A::Egress>, A::EgressTag,
        { listener::IOV_CAP }, writer::Reserve<A::EgressMode>,
    >,
    runtime: &mut <A::Wire as wire::Spec>::Runtime<'w, 'd, ID>,
    pending: &pending::Queue<'d, ID>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut driver::Context<'_, 'd>,
) where
    ID: Identity + 'd,
    A: handler::Application<'d, ID>,
{
    let key = recv.rearm.key();
    let close = {
        let connection = &mut **resident.get_mut();
        connection.control.engine.ready_handle().set_target(key.target().dispatch());
        let now = driver.driver_ref().clock().now();
        deadlines.open(&mut connection.control, now);
        let types::Connection { control: source, state } = connection;
        let conn::State { conn: app_state, control: state, .. } = state;
        let (_, queue) = egress.lanes.bind_mut(key);
        let scope = conn::Ctx {
            source: &mut *source, state: &mut *state,
            schedule: Some(&mut *deadlines), writes: &mut *writes, slots: flights,
            pending: pending.bound(key), queue, work: turn.reborrow().app(),
        };
        match A::accept(app.as_mut(), app_state, scope) {
            receive::Outcome::CloseAfter => {
                source.close_after();
                false
            }
            receive::Outcome::Failed(cause) => {
                state.fail(conn::Failure::Application(cause));
                true
            }
            receive::Outcome::Continue => false,
        }
    };
    if close {
        drop(writer::close(
            resident, recv, writes, app, accept, deadlines,
            flights, egress, runtime, pending, turn, driver,
        ));
        return;
    }
    if let Err(failure) = recv.rearm.submit(&mut **resident.get_mut(), flights, driver) {
        resident.get_mut().state.control.fail(conn::Failure::Submit(failure));
        drop(writer::close(
            resident, recv, writes, app, accept, deadlines,
            flights, egress, runtime, pending, turn, driver,
        ));
        return;
    }
    let close = {
        let (_, queue) = egress.lanes.bind_mut(key);
        phase::current(&mut resident, &mut recv, app.as_ref(), queue, pending.bound(key), None)
    };
    if close {
        drop(writer::close(
            resident, recv, writes, app, accept, deadlines,
            flights, egress, runtime, pending, turn, driver,
        ));
    }
}
