use dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{self, Reclaimed, kind},
};
use std::{marker, mem, pin, time};

use dope_sys::engine::{register, shutdown};
use native::sealed;
use o3::base::cell::{brand, region};

use crate::{
    Engine, Reported,
    driver::{
        self, Local, Native,
        result::poll,
        retained::flight,
        route,
        schedule::{clock, state},
        storage,
    },
    executor::{
        self, boot,
        drive::{self, block, turn::scope::Boot},
        session,
    },
    io::{
        event::{Retained, net::accept},
        transfer,
    },
    ring::{retire, sealed::fail},
    topology::lending,
};

pub mod creation;
pub mod domain;
pub mod finish;
pub mod native;

/// Application completions still require ordinary driver dispatch before startup.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Busy;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Failure {
    pub cause: shutdown::Cause<poll::Cause>,
    pub release: Option<crate::Errno>,
}

pub(crate) enum Shutdown {
    Fresh,
    Observed,
}

/// Generation-owned source and the policy responsible for its transitions.
pub struct Lifecycle<'d, Report> {
    pub(crate) local: Local<'d>,
    pub(crate) source: Option<register::Source<'d>>,
    pub(crate) pending: Option<Shutdown>,
    pub(crate) refresh: Option<(route::Route, crate::Errno)>,
    pub(crate) report: &'d mut Report,
}

impl<'d, Report: event::Report<Event = Reported>> Lifecycle<'d, Report> {
    pub fn context(&mut self) -> &mut driver::Local<'d> {
        &mut self.local
    }

    pub fn driver_ref(&self) -> driver::Reference<'d> {
        self.local.driver
    }

    /// Reports one exact cancellation rejection to this scope's mandatory observer.
    pub fn rejected(&mut self, failure: &crate::CancelRejection) {
        self.report.report(failure.into());
    }

    pub fn close_error(&mut self, target: route::Target<'d, impl route::Tag>, cause: crate::Errno) {
        self.report.report(Reclaimed::CloseRoute {
            target: target.dispatch().into_token(),
            cause,
        });
    }

    /// Reports a consumed accept failure with its original driver-bound target.
    pub fn accept_error(
        &mut self,
        target: route::Erased<'d, kind::Accept>,
        cause: accept::Failure,
        flow: Flow,
    ) {
        self.report.report(Reclaimed::AcceptRoute {
            target: target.into_token(),
            cause,
            flow,
        });
    }

    /// Reports one already classified receive control or released data prefix.
    pub fn received(
        &mut self,
        target: route::Erased<'d, kind::Recv, impl route::Selection>,
        flow: Flow,
        result: Result<transfer::Len, crate::Errno>,
    ) {
        self.report.report(Reclaimed::RecvRoute {
            target: target.into_token(),
            result,
            flow,
        });
    }

    fn enter<const WAIT: bool>(
        &mut self,
        work: state::Reactor<'_, 'd>,
        timeout: Option<time::Duration>,
    ) -> Result<bool, poll::Error> {
        let deferred = work.reclaim(self);
        let busy = self.local.retry
            || WAIT && self.pending.is_some()
            || matches!(deferred, state::Deferred::Unknown) && self.local.driver.has_deferred()
            || WAIT && self.local.driver.ready().has_ready();
        let pending = self
            .local
            .backend
            .enter::<WAIT>(timeout, busy, work.quota.item())
            .map_err(poll::Error::from_backend)?;
        self.local.retry = false;
        Ok(pending)
    }

    pub fn commit(&mut self, work: state::Reactor<'_, 'd>) -> Result<poll::Commit, poll::Error> {
        Ok(if self.enter::<false>(work, None)? {
            poll::Commit::Pending
        } else {
            poll::Commit::Drained
        })
    }

    pub fn wait(
        &mut self,
        work: state::Reactor<'_, 'd>,
        timeout: Option<time::Duration>,
    ) -> Result<(), poll::Error> {
        self.enter::<true>(work, timeout)?;
        Ok(())
    }

    pub fn release<T>(&mut self, owner: T) {
        drop(owner);
        self.retire();
    }

    pub(crate) fn retire(&mut self) {
        let view = self.local.driver.descriptors().retirement();
        if let Err(cause) = retire::drain(self.local.backend, view, view.pending(), self.report)
            .map_err(poll::Cause::from)
        {
            self.report.report(Reclaimed::Reactor(cause));
        }
    }

    fn finish<const STOP: bool, const RESUME: bool>(&mut self) {
        if self.local.backend.retired.is_some() {
            return;
        }
        sealed::reclaim(&mut self.local, usize::MAX);
        if let Err(cause) = Engine::finish(self, shutdown::Mode::<STOP, RESUME>) {
            fail(self, cause);
        }
    }

    fn stop<const RESUME: bool>(&mut self) -> Quiescent<'d> {
        self.finish::<true, RESUME>();
        Quiescent {
            _driver: self.local.driver.brand,
        }
    }
}

pub(in crate::driver) struct Quiescent<'d> {
    _driver: driver::Invariant<'d>,
}

/// Owns one native generation and every authority lent while it is running.
pub struct Core<'env: 'd, 'd, Q, Report> {
    pub(crate) lifecycle: Lifecycle<'d, Report>,
    pub(crate) work: state::Core<'d>,
    pub(crate) token: region::Token<brand::Identity<'d>>,
    pub(crate) pending: Option<Retained<'d>>,
    pub(crate) source: &'d Q,
    environment: marker::PhantomData<&'env mut &'env ()>,
}

impl<'env, 'd, Q, Report: event::Report<Event = Reported>> Core<'env, 'd, Q, Report> {
    fn enter(
        backend: Native<'d>,
        flights: &'d mut flight::Arena,
        shared: driver::ReceiveRoot<'d>,
        source: &'d register::Owner<Q>,
        report: &'d mut Report,
        seed: region::Seed<'d>,
    ) -> (Self, region::Seed<'d, ((), ())>) {
        let (trunk, leaf) = seed.split();
        let (trunk, flight) = trunk.split();
        let (token, regions) = brand::Identity::claim(trunk);
        let flights = flight::Installed::new(flights, flight.token(), backend.authority());
        let local = Local {
            driver: driver::Reference::new(shared, regions.0.proof()),
            backend,
            retry: false,
            flights,
            region: regions,
        };
        let core = Self {
            work: state::Core::new(local.driver),
            lifecycle: Lifecycle {
                local,
                source: source.descriptor(),
                pending: None,
                refresh: None,
                report,
            },
            token,
            pending: None,
            source: source.owner(),
            environment: marker::PhantomData,
        };
        (core, leaf)
    }

    pub(crate) fn install<'app, D>(
        &'app mut self,
        start: clock::Sample,
        backing: pin::Pin<
            &'app region::Value<brand::Identity<'d>, executor::raw::Stored<D, D::ParkPlan>>,
        >,
    ) -> session::App<'app, 'env, 'd, D, Report, Q>
    where
        'd: 'app,
        D: executor::raw::App<'d>,
    {
        let (token, driver, schedule) = self.split();
        schedule.sample(start);
        let mut install = Install::new(backing, driver.driver_ref());
        D::install(
            lending::Project::<D>::exclusive(token.pin_mut(backing).project().app),
            install.reborrow(),
        );
        session::App {
            core: self,
            stored: backing,
            install,
        }
    }

    pub fn drive<R>(&mut self, root: R) -> Result<R::Output, drive::Error>
    where
        R: boot::Root<'d>,
        Q: executor::Startup,
    {
        self.active()?;
        let observer = self.source;
        let state = Boot::try_new(self).map_err(drive::Error::from);
        block::run_boot(state, root, observer)
    }

    pub fn driver(&mut self) -> &mut Local<'d> {
        &mut self.lifecycle.local
    }

    pub fn driver_ref(&self) -> driver::Reference<'d> {
        self.lifecycle.driver_ref()
    }

    pub fn split(
        &mut self,
    ) -> (
        &mut region::Token<brand::Identity<'d>>,
        &mut Lifecycle<'d, Report>,
        &mut state::Core<'d>,
    ) {
        (&mut self.token, &mut self.lifecycle, &mut self.work)
    }

    pub(crate) fn active(&self) -> Result<(), drive::Error> {
        match self.lifecycle.local.backend.retired {
            Some(_) => Err(drive::Error::Retired),
            None => Ok(()),
        }
    }

    pub fn try_boot(&self) -> Result<(), Busy> {
        if self.lifecycle.local.flights.is_pending() {
            Err(Busy)
        } else {
            Ok(())
        }
    }

    fn run_storage<S, I, F, R, E, D>(
        mut self,
        plan: S,
        op: (I, F),
        domains: &'d mut D,
        seed: region::Seed<'d, ((), ())>,
    ) -> (Result<R, E>, Closed)
    where
        S: storage::Build + 'd,
        E: domain::Refuse<Q, (I, F), Cause = S::Error>,
        I: 'd,
        F: for<'life, 'p> FnOnce(
            I,
            storage::Loan<'life, 'p, 'd, S>,
            &mut Self,
            &'d mut D,
            region::Seed<'d, ((), ())>,
        ) -> R,
    {
        let (mut backing, owned) = match plan.try_store() {
            Ok(storage) => storage,
            Err(cause) => {
                let error = E::reject(self.source, cause, op);
                return (Err(error), self.retire());
            }
        };
        match plan.try_build(
            owned,
            &mut backing,
            storage::Context::new(&mut self.lifecycle.local),
        ) {
            Ok(value) => {
                let store = pin::pin!(value);
                let (input, body) = op;
                let output = body(
                    input,
                    storage::Loan::new(store.as_ref()),
                    &mut self,
                    domains,
                    seed,
                );
                (Ok(output), self.retire())
            }
            Err(cause) => {
                let error = E::reject(self.source, cause, op);
                (Err(error), self.retire())
            }
        }
    }

    fn retire(mut self) -> Closed {
        self.pending = None;
        if let Some(Shutdown::Fresh) = self.lifecycle.pending.take() {
            self.lifecycle.report.report(Reclaimed::Shutdown);
        }
        let proof = self.lifecycle.stop::<false>();
        self.lifecycle.local.flights.stop(proof);
        Closed(())
    }
}

/// Native retirement has succeeded for the exact generation being ended.
pub struct Closed(());

const _: () = {
    assert!(mem::size_of::<Closed>() == 0);
};

/// Proof that nested resources are installed beneath their pinned owner.
#[must_use]
pub struct Install<'a, 'd> {
    owner: marker::PhantomData<&'a mut &'a ()>,
    _driver: driver::Invariant<'d>,
}

impl<'a, 'd> Install<'a, 'd> {
    fn new<S, P>(
        _: pin::Pin<&'a region::Value<brand::Identity<'d>, executor::raw::Stored<S, P>>>,
        driver: driver::Reference<'d>,
    ) -> Self {
        Self {
            owner: marker::PhantomData,
            _driver: driver.brand,
        }
    }

    pub fn reborrow(&mut self) -> Install<'_, 'd> {
        Install {
            owner: marker::PhantomData,
            _driver: self._driver,
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Install<'static, 'static>>() == 0);
    assert!(mem::align_of::<Install<'static, 'static>>() == 1);
};
