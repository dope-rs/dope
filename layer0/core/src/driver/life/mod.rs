use std::{marker, mem, pin, time};

#[cfg(target_os = "linux")]
use crate::{Backend, ring::cqe::Envelope};
#[cfg(target_os = "macos")]
use dope_sys::io::reactor::ready::{self, Backend as _};
#[cfg(target_os = "macos")]
use dope_sys::memory::Context as _;
use dope_sys::{engine, engine::register};
#[cfg(target_os = "linux")]
use dope_sys::{
    engine::ring::{Backend as _, Context},
    io::{
        reactor::submit::{self, Control, Poll as _, Ready as _},
        socket::option::tuning::Quiesce as _,
    },
    ring::{
        enter,
        ready::{Complete as _, Ready as _},
    },
    table::token::Codec as _,
};
use finish::Finish;
use native::drain;
#[cfg(target_os = "linux")]
use native::host::Host;
use o3::base::{
    cell::{brand, region},
    marker::ThreadBound,
};
#[cfg(target_os = "linux")]
use o3::mem::slot;
use recovery::Cause;

use crate::{
    completion, driver,
    driver::{Local, Native},
    driver::{
        result::{poll, poll::fault},
        retained::flight::cancel,
        route::{self, kind},
    },
    driver::{
        retained::flight, route::lease::Registry, schedule, schedule::state, storage,
        storage::resident,
    },
    executor::{self, drive, drive::turn::scope::Boot, session},
    io::event::{batch, net::accept},
    io::{self, transfer},
};

pub mod creation;
pub mod domain;
pub mod finish;
pub(crate) mod native;
pub mod recovery;

/// Application completions still require ordinary driver dispatch before startup.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Busy;

/// Owner-bound primitives for generated installation roots.
pub mod raw;

/// Generation-owned source and the policy responsible for its transitions.
pub struct Lifecycle<'d, Report> {
    pub(crate) local: Local<'d>,
    pub(crate) source: Option<register::Source<'d>>,
    pub(crate) resuming: bool,
    pub(crate) pending: bool,
    pub(crate) report: &'d mut Report,
}

impl<'d, Report: io::Report> Lifecycle<'d, Report> {
    pub fn context(&mut self) -> &mut driver::Local<'d> {
        &mut self.local
    }

    pub fn driver_ref(&self) -> driver::Reference<'d> {
        self.local.driver
    }

    pub(crate) fn shutdown(&mut self) {
        let owned = self.source.take().is_some();
        if self.resuming && owned {
            self.pending = true;
            return;
        }
        self.report.report(io::Reclaimed::Shutdown);
    }

    /// Reports one exact cancellation rejection to this scope's mandatory observer.
    pub fn rejected(&mut self, failure: cancel::Failure) {
        match failure {
            #[cfg(target_os = "macos")]
            failure => self.report.report(io::Reclaimed::Cancellation(failure)),
        }
    }

    /// Reports a consumed accept failure with its original driver-bound target.
    pub fn accept_error(
        &mut self,
        target: route::Erased<'d, kind::Accept>,
        cause: accept::Failure,
        flow: batch::Flow,
    ) {
        self.report.report(io::Reclaimed::AcceptRoute {
            target: target.into_token(),
            cause,
            flow,
        });
    }

    /// Reports one already classified receive control or released data prefix.
    pub fn received(
        &mut self,
        target: route::Erased<'d, kind::Recv, impl route::Selection>,
        flow: batch::Flow,
        result: Result<transfer::Len, crate::Errno>,
    ) {
        self.report.report(io::Reclaimed::RecvRoute {
            target: target.into_token(),
            result,
            flow,
        });
    }

    pub fn commit(&mut self, work: state::Reactor<'_, 'd>) -> Result<poll::Commit, poll::Error> {
        work.reclaim(self);
        let retry = self.local.retry;
        let owner = self.driver_ref();
        #[cfg(target_os = "linux")]
        let pending = {
            use dope_sys::{
                engine::ring::{Backend as _, Context},
                io::reactor::submit::Queue as _,
                ring::ready::Ready as _,
            };
            drop(work.quota);
            let backend = &mut *self.local.backend;
            let busy = retry
                || owner.has_deferred()
                || dope_uring::Progress::<<Host<Backend> as Context>::Token>::has_pending(
                    backend.tuning(),
                );
            backend.ring().commit().map_err(poll::Error::from_backend)?;
            busy || !backend.ring().submission().is_empty()
        };
        #[cfg(target_os = "macos")]
        let pending = {
            use dope_sys::io::reactor::ready::Backend as _;
            let quota = work.quota;
            let backend = &mut *self.local.backend;
            if backend.has_changes() && quota.remaining() != 0 {
                // SAFETY: the same lifecycle retains this backend and its live owners.
                unsafe { backend.poll(&quota, Some(time::Duration::ZERO), quota.remaining(), 0) }
                    .map_err(poll::Error::from_backend)?;
            }
            backend.check().map_err(poll::Error::from_backend)?;
            let changes = backend.has_changes();
            drop(quota);
            let pending = retry || owner.has_deferred();
            changes || pending
        };
        self.local.retry = false;
        Ok(if pending {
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
        work.reclaim(self);
        let owner = self.driver_ref();
        let busy =
            self.local.retry || self.pending || owner.has_deferred() || owner.ready().has_ready();
        let mut native = native::Access::new(&mut self.local);
        // SAFETY: The lifecycle retains this driver's registered storage and branded
        // flight owners throughout maintenance and native completion processing.
        unsafe { engine::raw::Poll::wait(native.as_mut(), work.quota, timeout, busy) }
            .map_err(poll::Error::from_backend)?;
        self.local.retry = false;
        Ok(())
    }

    pub(crate) fn retire(&mut self) {
        while let Some(pending) = self.local.driver.descriptors().retirement().pending() {
            if pending.submit(self).is_pending() {
                break;
            }
        }
    }

    fn completions(&mut self) -> Result<(), fault::Fault> {
        let mut first = None;
        loop {
            #[cfg(target_os = "linux")]
            let result = {
                let mut storage = mem::MaybeUninit::uninit();
                let mut packet =
                    match Envelope::next(slot::raw::Vacant::new(&mut storage), &mut self.local) {
                        Some(Some(packet)) => packet,
                        Some(None) => continue,
                        None => break,
                    };
                completion::reclaim(self, packet.get_mut())
            };
            #[cfg(target_os = "macos")]
            let result = {
                let Some(entry) = self.local.backend.next() else {
                    break;
                };
                completion::reclaim(self, entry)
            };
            if let Err(cause) = result {
                first.get_or_insert(cause);
                self.report.report(io::Reclaimed::Fault(cause));
            }
        }
        match first {
            None => Ok(()),
            Some(cause) => Err(cause),
        }
    }

    #[cfg(target_os = "linux")]
    fn acquired(&mut self) -> Result<(), Cause> {
        self.local.backend.ring().acquire();
        loop {
            if let Err(cause) = self.completions() {
                self.local.backend.ring().publish();
                return Err(Cause::Completion(cause));
            }
            if self.local.backend.ring().refresh().get() == 0 {
                return Ok(());
            }
        }
    }

    #[cfg(target_os = "linux")]
    fn drain(&mut self) -> Result<(), Cause> {
        loop {
            self.acquired()?;
            match self.local.backend.ring().advance().map_err(Cause::file)? {
                enter::Progress::Entered => continue,
                enter::Progress::Idle => {
                    if !self.local.flights.is_pending() {
                        return Ok(());
                    }
                }
            }
            self.local
                .backend
                .ring()
                .try_wait(None)
                .map_err(Cause::file)?;
        }
    }

    #[cfg(target_os = "linux")]
    fn try_stop(&mut self) -> Result<(), Cause> {
        dope_uring::Progress::<<Host<Backend> as Context>::Token>::cancel_all(
            self.local.backend.tuning(),
        );
        self.local.backend.ring().submit().map_err(Cause::file)?;
        self.local
            .backend
            .ring()
            .cancel_all()
            .map_err(Cause::file)?;
        self.drain()?;
        if !self.local.backend.tuning().is_quiescent() {
            return Err(Cause::Tuning);
        }
        self.try_reap()
    }

    fn try_reap(&mut self) -> Result<(), Cause> {
        #[cfg(target_os = "linux")]
        {
            loop {
                self.retire();
                self.local.backend.ring().submit().map_err(Cause::file)?;
                self.drain()?;
                let files = self.local.driver.descriptors().retirement();
                if files.has_inflight() {
                    self.local
                        .backend
                        .ring()
                        .try_wait(None)
                        .map_err(Cause::file)?;
                    continue;
                }
                if !files.has_pending() {
                    break;
                }
            }
            self.local.backend.ring().flush();
            if self.local.backend.tuning().is_quiescent() {
                Ok(())
            } else {
                Err(Cause::Tuning)
            }
        }
        #[cfg(target_os = "macos")]
        {
            let reactor = match self.local.backend.quiesce() {
                Ok(()) => None,
                Err(ready::Failures { first, rest }) => {
                    self.report
                        .report(io::Reclaimed::Reactor(poll::Cause::from(first)));
                    for cause in rest.into_iter().flatten() {
                        self.report
                            .report(io::Reclaimed::Reactor(poll::Cause::from(cause)));
                    }
                    Some(first)
                }
            };
            let done = self.completions().err();
            match (reactor, done) {
                (None, None) => {
                    self.retire();
                    Ok(())
                }
                (None, Some(cause)) => Err(Cause::Completion(cause)),
                (Some(cause), done) => Err(Cause::Reactor {
                    cause: poll::Cause::from(cause),
                    completion: done,
                }),
            }
        }
    }

    fn stop(&mut self) {
        native::Access::new(&mut self.local).reclaim(usize::MAX);
        drain::routes(&mut self.local);
        #[cfg(target_os = "linux")]
        let result = self.try_stop();
        #[cfg(target_os = "macos")]
        let result = self.try_reap();
        if let Err(cause) = result {
            recovery::terminate(cause);
        }
        self.local.flights.finish();
    }

    fn suspend(&mut self) {
        self.resuming = true;
        self.stop();
    }
}

struct Key<'app, 'd: 'app, D> {
    anchor: raw::Anchor<'app>,
    driver: marker::PhantomData<*mut &'d ()>,
    owner: marker::PhantomData<*mut D>,
}

/// Owns one native generation and every authority lent while it is running.
pub struct Core<'env: 'd, 'd, Q, Report> {
    pub(crate) lifecycle: Lifecycle<'d, Report>,
    pub(crate) work: state::Core<'d>,
    pub(crate) token: region::Token<brand::Identity<'d>>,
    pub(crate) pending: Option<io::Event<'d>>,
    pub(crate) source: &'d Q,
    environment: marker::PhantomData<&'env mut &'env ()>,
}

impl<'env: 'd, 'd, Q, Report: io::Report> Core<'env, 'd, Q, Report> {
    pub(crate) fn install<'app, D>(
        &'app mut self,
        start: schedule::clock::Sample,
        backing: pin::Pin<&'app executor::raw::Backing<'d, D>>,
    ) -> session::App<'app, 'env, 'd, D, Report, Q>
    where
        'd: 'app,
        D: executor::raw::App<'d>,
    {
        let (token, driver, schedule) = self.split();
        schedule.sample(start);
        let stored = backing.pin();
        let key: Key<'app, 'd, D> = Key {
            anchor: raw::Anchor::new(),
            driver: marker::PhantomData,
            owner: marker::PhantomData,
        };
        let mut install = Install::new(key, driver.driver_ref());
        D::install(token.pin_mut(stored).project().app, install.reborrow());
        session::App {
            core: self,
            stored,
            install,
        }
    }

    /// # Safety
    /// Resume only the exact stopped head and plan returned by child native finish.
    pub(crate) unsafe fn resume<'app, D>(
        &'app mut self,
        backing: pin::Pin<&'app executor::raw::Backing<'d, D>>,
    ) -> session::App<'app, 'env, 'd, D, Report, Q>
    where
        'd: 'app,
        D: executor::raw::App<'d>,
    {
        let stored = backing.pin();
        let driver = self.driver_ref();
        let key: Key<'app, 'd, D> = Key {
            anchor: raw::Anchor::new(),
            driver: marker::PhantomData,
            owner: marker::PhantomData,
        };
        // SAFETY: child native finish ended the loans of this exact stopped parent.
        unsafe { D::released(self.token.pin_mut(stored).project().app) };
        let install = Install::new(key, driver);
        session::App {
            core: self,
            stored,
            install,
        }
    }

    pub(crate) fn shutdown<'app, D>(
        app: &mut session::App<'app, 'env, 'd, D, Report, Q>,
        start: schedule::clock::Sample,
    ) where
        'd: 'app,
        D: executor::raw::App<'d>,
    {
        let (token, driver, schedule) = app.core.split();
        let turn = schedule.begin_at(start);
        let mut owner = token.pin_mut(app.stored).project().app;
        // SAFETY: the generative client body ended before shutdown of its owner.
        unsafe { D::released(owner.as_mut()) };
        D::shutdown(owner, turn.turn(), driver);
    }

    pub fn drive<R>(&mut self, root: R) -> Result<R::Output, drive::Error>
    where
        R: executor::boot::Root<'d>,
        Q: executor::Startup,
    {
        let observer = self.source;
        let state = Boot::try_new(self).map_err(drive::Error::from);
        drive::block::run_boot(state, root, observer)
    }

    pub fn driver(&mut self) -> &mut Local<'d> {
        &mut self.lifecycle.local
    }

    pub fn driver_ref(&self) -> driver::Reference<'d> {
        self.lifecycle.driver_ref()
    }

    pub fn source(&self) -> &'d Q {
        self.source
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

    pub fn try_boot(&self) -> Result<(), Busy> {
        if self.lifecycle.local.flights.is_pending() {
            Err(Busy)
        } else {
            Ok(())
        }
    }

    pub fn quiesce(&mut self) {
        self.lifecycle.suspend();
        self.rearm();
    }

    pub(crate) fn finish<'app, H, T>(
        app: session::App<'app, 'env, 'd, H::Joined<T>, Report, Q>,
        forced: bool,
    ) -> (H::Retired, Option<dope_sys::Errno>)
    where
        'd: 'app,
        H: crate::topology::lending::raw::Head<'d>,
        T: crate::executor::raw::App<'d>,
    {
        let session::App {
            core,
            stored,
            install,
        } = app;
        core.pending = None;
        let result = {
            let mut finish = Finish::new(&mut core.lifecycle, forced);
            let stored = core.token.pin_mut(stored).project();
            // SAFETY: the sole stopped App consumed its root and Install after native suspension.
            let output = unsafe { H::retire::<T>(stored.app, install, &mut finish, stored.park) };
            (output, finish.disarm_error())
        };
        core.rearm();
        result
    }

    fn run_storage<S, I, F, R, E, Reject>(
        &mut self,
        plan: S,
        input: I,
        body: F,
        rejected: Reject,
    ) -> (Result<R, E>, epochs::Closed)
    where
        S: storage::Build + 'd,
        Reject: FnOnce(&Q, S::Error, I, F) -> E,
        I: 'd,
        F: for<'life, 'p> FnOnce(I, storage::Loan<'life, 'p, 'd, S>, &mut Self) -> R,
    {
        let (mut backing, owned) = match plan.try_store() {
            Ok(storage) => storage,
            Err(cause) => {
                let error = rejected(self.source, cause, input, body);
                let proof = self.retire();
                return (Err(error), proof);
            }
        };
        match plan.try_build(
            owned,
            &mut backing,
            storage::Context::new(&mut self.lifecycle.local),
        ) {
            Ok(value) => {
                let store = pin::pin!(value);
                let output = body(input, storage::Loan::new(store.as_ref()), self);
                let proof = self.retire();
                (Ok(output), proof)
            }
            Err(cause) => {
                let error = rejected(self.source, cause, input, body);
                let proof = self.retire();
                (Err(error), proof)
            }
        }
    }

    fn retire(&mut self) -> epochs::Closed {
        self.pending = None;
        if mem::take(&mut self.lifecycle.pending) {
            self.lifecycle.report.report(io::Reclaimed::Shutdown);
        }
        self.lifecycle.stop();
        self.reap();
        epochs::Closed { _seal: () }
    }

    #[cfg(target_os = "linux")]
    fn try_rearm(&mut self) -> Result<(), Cause> {
        'retire: loop {
            self.lifecycle.retire();
            self.lifecycle
                .local
                .backend
                .ring()
                .submit()
                .map_err(Cause::file)?;
            loop {
                self.lifecycle.acquired()?;
                let source = self.lifecycle.source;
                let files = self.lifecycle.local.driver.descriptors().retirement();
                let flights = self.lifecycle.local.flights;
                let (ring, tuning) = self.lifecycle.local.backend.split();
                let Some(vacancy) = ring.try_idle().map_err(Cause::file)? else {
                    continue;
                };
                if flights.is_pending() {
                    drop(vacancy);
                    ring.try_wait(None).map_err(Cause::file)?;
                    continue;
                }
                if files.has_inflight() {
                    drop(vacancy);
                    ring.try_wait(None).map_err(Cause::file)?;
                    continue 'retire;
                }
                if files.has_pending() {
                    continue 'retire;
                }
                if !tuning.is_quiescent() {
                    return Err(Cause::Tuning);
                }
                if let Some(source) = source {
                    let entry = <Backend as Control>::Poll::new(
                        source,
                        <Host<Backend> as Context>::Token::shutdown(),
                    );
                    // SAFETY: this generation retains the exact descriptor; the idle ring owns
                    // this vacancy, and no SQPOLL can submit before the owned next poll.
                    unsafe { submit::raw::Vacancy::borrow(vacancy, entry.entry()) }.push();
                }
                return Ok(());
            }
        }
    }

    fn reap(&mut self) {
        native::Access::new(&mut self.lifecycle.local).reclaim(usize::MAX);
        drain::routes(&mut self.lifecycle.local);
        if let Err(cause) = self.lifecycle.try_reap() {
            recovery::terminate(cause);
        }
        self.lifecycle.local.flights.finish();
    }

    fn rearm(&mut self) {
        native::Access::new(&mut self.lifecycle.local).reclaim(usize::MAX);
        drain::routes(&mut self.lifecycle.local);
        #[cfg(target_os = "linux")]
        let result = self.try_rearm();
        #[cfg(target_os = "macos")]
        let result = self.lifecycle.try_reap();
        if let Err(cause) = result {
            recovery::terminate(cause);
        }
        self.lifecycle.resuming = false;
    }
}

mod epochs;

struct Root<'native, 'env, Q, Report> {
    flights: &'native mut flight::Arena,
    resident: &'native mut resident::Arena,
    source: &'native domain::Source<Q>,
    report: &'env mut Report,
}

impl<'env, Q, Report: io::Report> Root<'_, 'env, Q, Report> {
    fn enter<'d>(
        &'d mut self,
        shared: driver::ReceiveRoot<'d>,
        token: region::Token<brand::Identity<'d>>,
        regions: (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
        backend: Native<'d>,
    ) -> Core<'env, 'd, Q, Report>
    where
        'env: 'd,
    {
        let alloc = self.resident.enter(&regions.0);
        let local = Local {
            driver: driver::Reference::new(shared),
            backend,
            retry: false,
            flights: &*self.flights,
            resident: alloc,
            routes: Registry::new(),
            region: regions,
        };
        Core {
            work: state::Core::new(local.driver),
            lifecycle: Lifecycle {
                local,
                source: self.source.descriptor(),
                resuming: false,
                pending: false,
                report: &mut *self.report,
            },
            token,
            pending: None,
            source: &self.source.value,
            environment: marker::PhantomData,
        }
    }
}

/// Proof that nested resources are installed beneath their pinned owner.
#[must_use]
pub struct Install<'a, 'd> {
    owner: marker::PhantomData<(&'a mut raw::Anchor<'a>, ThreadBound)>,
    _driver: driver::Invariant<'d>,
}

impl<'a, 'd> Install<'a, 'd> {
    /// Binds installation to `root` and its driver generation.
    pub fn new<T: raw::Root<'a>>(root: T, driver: driver::Reference<'d>) -> Self {
        Self {
            owner: root.anchor().owner(),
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

unsafe impl<'app, 'd: 'app, D> raw::Root<'app> for Key<'app, 'd, D> {
    fn anchor(self) -> raw::Anchor<'app> {
        self.anchor
    }
}
