use std::pin;

use crate::client::conn::engine::liveness::Schedule as _;
use crate::network::connection::oneshot;
use crate::network::connection::oneshot::{Busy, Dispatch, Unsent};
use dope_core::{
    driver::{
        self, life,
        route::{self, Identity},
        schedule,
    },
    io::{
        self,
        event::{
            Member,
            net::{connect, send, socket},
        },
    },
};
use o3::mem::quota;

use crate::{
    app::env,
    client::{
        app, attempt,
        conn::engine,
        side::{self, registry},
    },
    timing,
};
type Machine<'r, 'w, 'd, ID, A, S, E, I> =
    engine::Machine<'w, 'd, ID, A, S, E, side::Enabled<&'r registry::Registry<'d, I, ID>>>;

pub(in crate::client) struct Turn<'a, 'r, 'w, 'd: 'w, ID: Identity + 'd, A, S, E, I>
where
    A: app::Lifecycle<'w, 'd, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    I: registry::Intent<'d, ID>,
{
    machine: pin::Pin<&'a mut Machine<'r, 'w, 'd, ID, A, S, E, I>>,
}

impl<'a, 'r, 'w, 'd: 'w, ID: Identity + 'd, A, S, E, I> Turn<'a, 'r, 'w, 'd, ID, A, S, E, I>
where
    A: app::Lifecycle<'w, 'd, ID>,
    S: attempt::Control<'d, E::Transport, ID>,
    E: env::Spec<Wire = A::Wire>,
    E::Transport: dope_net::Transport,
    I: registry::Intent<'d, ID>,
{
    pub(in crate::client) fn new(
        state: pin::Pin<&'a mut Machine<'r, 'w, 'd, ID, A, S, E, I>>,
    ) -> Self {
        Self { machine: state }
    }

    pub(in crate::client) fn poll(
        &mut self,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        let now = driver.driver_ref().clock().now();
        let target = self.machine.as_ref().backoff();
        let retry = self
            .machine
            .as_mut()
            .project()
            .links
            .liveness
            .retry_ready(now, target)
            .is_ready();
        if retry {
            let registry = self.machine.as_ref().project_ref().side.registry;
            registry.retry(turn.maint());
            if registry.pending().deferred {
                return;
            }
        }
        loop {
            let admit = self
                .machine
                .as_ref()
                .project_ref()
                .side
                .registry
                .take_request(turn.reborrow().app());
            match admit {
                quota::Admission::Item(req) => {
                    if self.try_submit(req, driver.context()).is_err() {
                        self.machine
                            .as_mut()
                            .project()
                            .links
                            .liveness
                            .defer_retry(now, target);
                    }
                }
                quota::Admission::Empty | quota::Admission::Exhausted => break,
            }
        }
        if retry {
            loop {
                let Some(lease) = turn.reborrow().maint().lease() else {
                    break;
                };
                if !self
                    .machine
                    .as_ref()
                    .project_ref()
                    .links
                    .liveness
                    .has_retries()
                {
                    break;
                }
                let result = {
                    let liveness = &mut self.machine.as_mut().project().links.liveness;
                    let before = side::Enabled::earliest(liveness);
                    // SAFETY: this installed Machine retains its original side pool.
                    let result =
                        unsafe { oneshot::raw::Io::new(&mut liveness.io.io, driver) }.retry_one();
                    liveness.sync(before, target);
                    result
                };
                let () = lease.into_parts().1;
                match result {
                    Ok(done) => self.settle(done),
                    Err(_) => {
                        self.machine
                            .as_mut()
                            .project()
                            .links
                            .liveness
                            .defer_retry(now, target);
                        break;
                    }
                }
            }
        }
        let this = self.machine.as_mut().project();
        this.links
            .liveness
            .finish_retry(this.side.registry.pending().deferred, target);
    }

    pub(in crate::client) fn cancel(
        &mut self,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        loop {
            let admit = self
                .machine
                .as_ref()
                .project_ref()
                .side
                .registry
                .take_cancel(turn.reborrow().maint());
            let stop = match admit {
                quota::Admission::Item(stop) => stop,
                quota::Admission::Empty | quota::Admission::Exhausted => return,
            };
            let local = stop.target().key().lane();
            let target = self.machine.as_ref().backoff();
            let liveness = &mut self.machine.as_mut().project().links.liveness;
            let before = side::Enabled::earliest(liveness);
            let done = liveness.io.io.try_cancel(local, driver);
            liveness.sync(before, target);
            let done = match done {
                Ok(done) => done,
                Err(cause) => {
                    self.machine
                        .as_ref()
                        .project_ref()
                        .side
                        .registry
                        .fail_cancel(stop, cause);
                    continue;
                }
            };
            let ticket = match done {
                oneshot::Progress::Complete {
                    authority: owner, ..
                } => Some(owner),
                oneshot::Progress::Idle | oneshot::Progress::Pending => None,
            };
            self.machine
                .as_mut()
                .project()
                .side
                .registry
                .end_cancel(stop, ticket);
        }
    }

    pub(in crate::client) fn socket(
        &mut self,
        done: o3::mem::slot::Occupied<'_, socket::Completion<'d>>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        let target = self.machine.as_ref().backoff();
        let liveness = &mut self.machine.as_mut().project().links.liveness;
        let before = side::Enabled::earliest(liveness);
        // SAFETY: this installed Machine retains its original side pool.
        let step = unsafe { oneshot::raw::Io::new(&mut liveness.io.io, driver) }.socket(done);
        liveness.sync(before, target);
        self.settle(step);
    }

    pub(in crate::client) fn connect<'event, K: route::Selection>(
        &mut self,
        done: Member<'event, 'd, connect::Completion<'d>, K>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<(), Member<'event, 'd, connect::Completion<'d>, K>> {
        let target = self.machine.as_ref().backoff();
        let liveness = &mut self.machine.as_mut().project().links.liveness;
        let before = side::Enabled::earliest(liveness);
        // SAFETY: this installed Machine retains its original side pool.
        let step = unsafe { oneshot::raw::Io::new(&mut liveness.io.io, driver) }.connect(done);
        liveness.sync(before, target);
        self.settle(step?);
        Ok(())
    }

    pub(in crate::client) fn send<'event, K: route::Selection>(
        &mut self,
        done: Member<'event, 'd, send::Completion<'d>, K>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<(), Member<'event, 'd, send::Completion<'d>, K>> {
        let target = self.machine.as_ref().backoff();
        let liveness = &mut self.machine.as_mut().project().links.liveness;
        let before = side::Enabled::earliest(liveness);
        // SAFETY: this installed Machine retains its original side pool.
        let step = unsafe { oneshot::raw::Io::new(&mut liveness.io.io, driver) }.send(done);
        liveness.sync(before, target);
        self.settle(step?);
        Ok(())
    }

    fn try_submit(
        &mut self,
        req: side::Request<'d, I::Payload, ID>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), Busy> {
        let target = req.target();
        let found = {
            let this = self.machine.as_ref().project_ref();
            match this.links.pool.slab.get(target.key().parts()) {
                Some(slot) if slot.control.is_connected() => {
                    Some((*this.links.addresses.prepared(slot), &slot.state))
                }
                _ => None,
            }
        };
        let Some((peer, state)) = found else {
            self.reject(req, side::Error::Stale);
            return Ok(());
        };
        let opts = state.options();
        let local = target.key().lane();
        let now = driver.driver_ref().clock().now();
        let span = <E::Timing as timing::Policy>::CONNECT_DEADLINE;
        let until = match now.try_add(span) {
            Ok(until) => until,
            Err(range) => {
                self.reject(req, side::Error::ConnectDeadline(range));
                return Ok(());
            }
        };
        let window = <E::Timing as timing::Policy>::SEND_DEADLINE;
        let target = self.machine.as_ref().backoff();
        let sent = {
            let this = self.machine.as_mut().project();
            let engine::liveness::Links {
                outbound: fds,
                liveness,
                ..
            } = this.links;
            let before = side::Enabled::earliest(liveness);
            let sent = liveness.io.io.try_send(
                fds,
                local,
                oneshot::Request {
                    address: peer,
                    options: opts,
                    authority: req.ticket,
                    payload: req.payload,
                    connect_deadline: until,
                    send_window: window,
                },
                driver,
            );
            liveness.sync(before, target);
            sent
        };
        let (req, cause) = match sent {
            Dispatch::Sent => return Ok(()),
            Dispatch::Unsent(Unsent::Busy {
                request: req,
                cause,
            }) => {
                let oneshot::Request {
                    authority: ticket,
                    payload,
                    ..
                } = req;
                self.machine
                    .as_mut()
                    .project()
                    .side
                    .registry
                    .defer(side::Request { ticket, payload });
                return Err(cause);
            }
            Dispatch::Unsent(Unsent::Exhausted(req, cause)) => (req, side::Error::Identity(cause)),
            Dispatch::Unsent(Unsent::Rejected {
                request: req,
                cause,
            }) => (req, side::Error::Delivery(oneshot::Error::Submit(cause))),
            Dispatch::Unsent(Unsent::Outside {
                request: req,
                cause,
            }) => (req, side::Error::Route(cause)),
        };
        self.machine
            .as_mut()
            .project()
            .side
            .registry
            .complete(req.authority, Err(cause));
        Ok(())
    }

    fn settle(&mut self, step: oneshot::Progress<side::Ticket<'d, ID>>) {
        let oneshot::Progress::Complete {
            authority: owner,
            result,
        } = step
        else {
            return;
        };
        self.machine
            .as_mut()
            .project()
            .side
            .registry
            .complete(owner, result.map_err(side::Error::Delivery));
    }

    fn reject(&mut self, req: side::Request<'d, I::Payload, ID>, error: side::Error) {
        let owner = req.reject();
        self.machine
            .as_mut()
            .project()
            .side
            .registry
            .complete(owner, Err(error));
    }
}
