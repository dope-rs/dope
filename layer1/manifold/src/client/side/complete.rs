use crate::{
    app::env,
    client::{
        app,
        conn::engine::liveness::{self, Links, Schedule},
        side::{self, registry},
    },
    network::{conn::oneshot, wire},
};
use dope_core::io::socket::Prepared;
use dope_core::{
    Errno,
    dope_sys::io::reactor::event::{Connect, Entry, Report, kind},
    driver::{
        life,
        retained::flight,
        route::{self, Identity},
        schedule::{self, ready},
    },
    io::{
        event::{Member, net::socket},
        fd::handles,
        transfer,
    },
};
use dope_net::link::egress::data;
use o3::mem::{quota, slot};
use std::convert::Infallible;

type Sent<'a, 'd, K> =
    Member<'a, 'd, Entry<flight::Complete<'d>, kind::Send, Result<transfer::Len, Errno>>, K>;
type Created<'a, 'd> = slot::Occupied<
    'a,
    Entry<flight::Complete<'d>, kind::Socket, Result<handles::CreatedSlot<'d>, socket::Failure>>,
>;
type Connected<'a, 'd, K> =
    Member<'a, 'd, Entry<flight::Complete<'d>, kind::Connect, Result<(), Connect>>, K>;
pub(in crate::client) trait Complete<'d, ID, P>: Schedule<'d, ID, P>
where
    ID: Identity + 'd,
    P: Prepared,
{
    fn poll<'w, const CANCEL: bool, N, E>(
        &self,
        _: Self::Side,
        _: &mut liveness::State<'d, ID, P, Self>,
        _: ready::Target<'d>,
        _: &mut Links<'w, 'd, ID, N, E>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        'd: 'w,
        E: env::Spec,
        E::Transport: dope_net::Transport<Prepared = P>,
        E::Wire: wire::Spec + 'd,
        N: app::Application<'w, 'd, E::Wire, ID>;
    fn resume(&self, _: Self::Side, _: &mut liveness::State<'d, ID, P, Self>, _: ready::Target<'d>);
    fn send<'event, K: route::Selection>(
        &self,
        _: Self::Side,
        _: &mut liveness::State<'d, ID, P, Self>,
        _: ready::Target<'d>,
        _: Sent<'event, 'd, K>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), Sent<'event, 'd, K>>;
    fn socket(
        &self,
        _: Self::Side,
        _: &mut liveness::State<'d, ID, P, Self>,
        _: ready::Target<'d>,
        _: Created<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    );
    fn connect<'event, K: route::Selection>(
        &self,
        _: Self::Side,
        _: &mut liveness::State<'d, ID, P, Self>,
        _: ready::Target<'d>,
        _: Connected<'event, 'd, K>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), Connected<'event, 'd, K>>;
}

impl<'d, ID, P> Complete<'d, ID, P> for side::Disabled
where
    ID: Identity + 'd,
    P: Prepared,
{
    fn poll<'w, const CANCEL: bool, N, E>(
        &self,
        proof: Infallible,
        _: &mut liveness::State<'d, ID, P, Self>,
        _: ready::Target<'d>,
        _: &mut Links<'w, 'd, ID, N, E>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        'd: 'w,
        E: env::Spec,
        E::Transport: dope_net::Transport<Prepared = P>,
        E::Wire: wire::Spec + 'd,
        N: app::Application<'w, 'd, E::Wire, ID>,
    {
        match proof {}
    }
    fn resume(
        &self,
        proof: Infallible,
        _: &mut liveness::State<'d, ID, P, Self>,
        _: ready::Target<'d>,
    ) {
        match proof {}
    }
    fn send<'event, K: route::Selection>(
        &self,
        proof: Infallible,
        _: &mut liveness::State<'d, ID, P, Self>,
        _: ready::Target<'d>,
        _: Sent<'event, 'd, K>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), Sent<'event, 'd, K>> {
        match proof {}
    }
    fn socket(
        &self,
        proof: Infallible,
        _: &mut liveness::State<'d, ID, P, Self>,
        _: ready::Target<'d>,
        _: Created<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        match proof {}
    }
    fn connect<'event, K: route::Selection>(
        &self,
        proof: Infallible,
        _: &mut liveness::State<'d, ID, P, Self>,
        _: ready::Target<'d>,
        _: Connected<'event, 'd, K>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), Connected<'event, 'd, K>> {
        match proof {}
    }
}

impl<'d, ID, P, I> Complete<'d, ID, P> for side::Enabled<&registry::Registry<'d, I, ID>>
where
    ID: Identity + 'd,
    P: Prepared,
    I: data::raw::StableOwner<'d> + 'd,
{
    fn poll<'w, const CANCEL: bool, N, E>(
        &self,
        _: (),
        timers: &mut liveness::State<'d, ID, P, Self>,
        target: ready::Target<'d>,
        links: &mut Links<'w, 'd, ID, N, E>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) where
        'd: 'w,
        E: env::Spec,
        E::Transport: dope_net::Transport<Prepared = P>,
        E::Wire: wire::Spec + 'd,
        N: app::Application<'w, 'd, E::Wire, ID>,
    {
        let registry = self.registry;
        if CANCEL {
            loop {
                let stop = match registry.take_cancel(turn.reborrow().maint()) {
                    quota::Admission::Item(stop) => stop,
                    quota::Admission::Empty | quota::Admission::Exhausted => return,
                };
                let before = Self::earliest(timers);
                let done = timers.io.io.try_cancel(stop.target().key().lane(), driver);
                timers.sync(before, target);
                match done {
                    Err(cause) => registry.fail_cancel(stop, cause),
                    Ok(progress) => {
                        let ticket = match progress {
                            oneshot::Progress::Complete {
                                authority: owner, ..
                            } => Some(owner),
                            oneshot::Progress::Idle | oneshot::Progress::Pending => None,
                        };
                        registry.end_cancel(stop, ticket);
                    }
                }
            }
        }
        let now = driver.driver_ref().clock().now();
        let retry = timers.retry_ready(now, target).is_ready();
        if retry {
            registry.retry(turn.maint());
            if registry.pending().deferred {
                return;
            }
        }
        while let quota::Admission::Item(result) = registry.submit(
            links,
            timers,
            turn.reborrow().app(),
            target,
            driver.context(),
        ) {
            if result.is_err() {
                timers.defer_retry(now, target);
            }
        }
        if retry {
            while let Some(lease) = turn.reborrow().maint().lease() {
                if !timers.io.io.has_retries() {
                    break;
                }
                let before = Self::earliest(timers);
                // SAFETY: the installed connector retains this pool until native completion.
                let result =
                    unsafe { oneshot::raw::Io::new(&mut timers.io.io, driver) }.retry_one();
                timers.sync(before, target);
                let () = lease.into_parts().1;
                match result {
                    Ok(done) => settle(registry, done),
                    Err(_) => {
                        timers.defer_retry(now, target);
                        break;
                    }
                }
            }
        }
        timers.finish_retry(registry.pending().deferred, target);
    }
    fn resume(
        &self,
        _: (),
        timers: &mut liveness::State<'d, ID, P, Self>,
        target: ready::Target<'d>,
    ) {
        timers.resume_retry(target);
    }
    fn send<'event, K: route::Selection>(
        &self,
        _: (),
        timers: &mut liveness::State<'d, ID, P, Self>,
        target: ready::Target<'d>,
        done: Sent<'event, 'd, K>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), Sent<'event, 'd, K>> {
        let before = Self::earliest(timers);
        // SAFETY: the installed connector retains this pool until native completion.
        let step = unsafe { oneshot::raw::Io::new(&mut timers.io.io, driver) }.send(done);
        timers.sync(before, target);
        settle(self.registry, step?);
        Ok(())
    }
    fn socket(
        &self,
        _: (),
        timers: &mut liveness::State<'d, ID, P, Self>,
        target: ready::Target<'d>,
        done: Created<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let before = Self::earliest(timers);
        // SAFETY: the installed connector retains this pool until native completion.
        let step = unsafe { oneshot::raw::Io::new(&mut timers.io.io, driver) }.socket(done);
        timers.sync(before, target);
        settle(self.registry, step);
    }
    fn connect<'event, K: route::Selection>(
        &self,
        _: (),
        timers: &mut liveness::State<'d, ID, P, Self>,
        target: ready::Target<'d>,
        done: Connected<'event, 'd, K>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), Connected<'event, 'd, K>> {
        let before = Self::earliest(timers);
        // SAFETY: the installed connector retains this pool until native completion.
        let step = unsafe { oneshot::raw::Io::new(&mut timers.io.io, driver) }.connect(done);
        timers.sync(before, target);
        settle(self.registry, step?);
        Ok(())
    }
}

fn settle<'d, ID, I>(
    registry: &registry::Registry<'d, I, ID>,
    step: oneshot::Progress<side::Ticket<'d, ID>>,
) where
    ID: Identity,
    I: data::raw::StableOwner<'d> + 'd,
{
    if let oneshot::Progress::Complete {
        authority: owner,
        result,
    } = step
    {
        registry.complete(owner, result.map_err(side::Error::Delivery));
    }
}
