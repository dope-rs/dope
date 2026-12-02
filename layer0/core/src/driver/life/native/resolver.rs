#[cfg(target_os = "linux")]
use std::mem;
use std::task;

use dope_sys::table::Retire;

#[cfg(target_os = "macos")]
use dope_sys::io::reactor::ready::Backend as _;
#[cfg(target_os = "linux")]
use dope_sys::{
    engine::ring::Backend as _,
    io::{
        reactor::submit::{Control, Poll as _, Ready as _},
        socket::option::tuning::Quiesce as _,
    },
    ring::{
        enter,
        ready::{Complete as _, Ready as _},
    },
    table::token::Codec as _,
};

use super::drain;
#[cfg(target_os = "macos")]
use crate::driver::result::poll;
use crate::{
    driver::{
        life::{
            Lifecycle, native,
            recovery::{self, Cause},
        },
        result::poll::fault,
    },
    io::{self, fd::domain::retire},
};

impl<'d, Report: io::Report> Lifecycle<'d, Report> {
    pub(crate) fn retire_descriptors(&mut self) {
        while let Some(pending) = self.local.driver.descriptors().retirement().pending() {
            if self.release(pending).is_pending() {
                break;
            }
        }
    }

    pub(super) fn release(&mut self, pending: retire::Pending<'d>) -> task::Poll<()> {
        let retire = self.local.driver.descriptors().retirement();
        match Retire::retire(&mut *self.local.backend, pending.classify(), retire) {
            task::Poll::Ready(done) => {
                #[cfg(target_os = "linux")]
                let dope_sys::table::closed::Submitted {} = done;
                #[cfg(target_os = "macos")]
                {
                    use dope_sys::table::closed::{Completed, File};
                    let Completed {
                        slot,
                        file,
                        reactor,
                    } = done;
                    let file = match file {
                        File::Missing(cause) => poll::Close::Missing(cause.into()),
                        File::Closed(result) => poll::Close::Closed(result),
                    };
                    self.report.report(io::Reclaimed::Close {
                        slot: slot.into(),
                        file,
                        reactor: reactor.map_err(poll::Cause::from),
                    });
                }
                task::Poll::Ready(())
            }
            task::Poll::Pending => task::Poll::Pending,
        }
    }

    fn completions(&mut self) -> Result<(), fault::Fault> {
        let mut first = None;
        loop {
            #[cfg(target_os = "linux")]
            let result = {
                let mut storage = mem::MaybeUninit::uninit();
                let mut packet = match crate::ring::cqe::Envelope::next(
                    o3::mem::slot::raw::Vacant::new(&mut storage),
                    &mut self.local,
                ) {
                    Some(Some(packet)) => packet,
                    Some(None) => continue,
                    None => break,
                };
                crate::completion::reclaim(self, packet.get_mut())
            };
            #[cfg(target_os = "macos")]
            let result = {
                let Some(entry) = self.local.backend.next() else {
                    break;
                };
                crate::completion::reclaim(self, entry)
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
    fn drain_native(&mut self) -> Result<(), Cause> {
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
    fn try_stop_native(&mut self) -> Result<(), Cause> {
        dope_uring::Progress::<crate::ring::cqe::Token>::cancel_all(self.local.backend.tuning());
        self.local.backend.ring().submit().map_err(Cause::file)?;
        self.local
            .backend
            .ring()
            .cancel_all()
            .map_err(Cause::file)?;
        self.drain_native()?;
        if !self.local.backend.tuning().is_quiescent() {
            return Err(Cause::Tuning);
        }
        self.try_reap_native()
    }

    #[cfg(target_os = "linux")]
    fn try_reap_native(&mut self) -> Result<(), Cause> {
        loop {
            self.retire_descriptors();
            self.local.backend.ring().submit().map_err(Cause::file)?;
            self.drain_native()?;
            let descriptors = self.local.driver.descriptors().retirement();
            if descriptors.has_inflight() {
                self.local
                    .backend
                    .ring()
                    .try_wait(None)
                    .map_err(Cause::file)?;
                continue;
            }
            if !descriptors.has_pending() {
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

    #[cfg(target_os = "linux")]
    fn try_resume_native(&mut self) -> Result<(), Cause> {
        'retire: loop {
            self.retire_descriptors();
            self.local.backend.ring().submit().map_err(Cause::file)?;
            loop {
                self.acquired()?;
                let source = self.source;
                let descriptors = self.local.driver.descriptors().retirement();
                let flights = self.local.flights;
                let (ring, tuning) = self.local.backend.split();
                let Some(vacancy) = ring.try_idle().map_err(Cause::file)? else {
                    continue;
                };
                if flights.is_pending() {
                    drop(vacancy);
                    ring.try_wait(None).map_err(Cause::file)?;
                    continue;
                }
                if descriptors.has_inflight() {
                    drop(vacancy);
                    ring.try_wait(None).map_err(Cause::file)?;
                    continue 'retire;
                }
                if descriptors.has_pending() {
                    continue 'retire;
                }
                if !tuning.is_quiescent() {
                    return Err(Cause::Tuning);
                }
                if let Some(source) = source {
                    let entry = <crate::Backend as Control>::Poll::new(
                        source,
                        crate::ring::cqe::Token::shutdown(),
                    );
                    // SAFETY: this generation retains the exact descriptor; the idle ring owns
                    // this vacancy, and no SQPOLL can submit before the owned next poll.
                    unsafe {
                        dope_sys::io::reactor::submit::raw::Vacancy::borrow(vacancy, entry.entry())
                    }
                    .push();
                }
                return Ok(());
            }
        }
    }

    #[cfg(target_os = "macos")]
    fn try_reap_native(&mut self) -> Result<(), Cause> {
        let reactor = match self.local.backend.quiesce() {
            Ok(()) => None,
            Err(dope_sys::io::reactor::ready::Failures { first, rest }) => {
                self.report
                    .report(io::Reclaimed::Reactor(poll::Cause::from(first)));
                for cause in rest.into_iter().flatten() {
                    self.report
                        .report(io::Reclaimed::Reactor(poll::Cause::from(cause)));
                }
                Some(first)
            }
        };
        let completion = self.completions().err();
        match (reactor, completion) {
            (None, None) => {
                self.retire_descriptors();
                Ok(())
            }
            (None, Some(cause)) => Err(Cause::Completion(cause)),
            (Some(cause), completion) => Err(Cause::Reactor {
                cause: poll::Cause::from(cause),
                completion,
            }),
        }
    }

    pub(in crate::driver::life) fn stop_native(&mut self) {
        native::Access::new(&mut self.local).reclaim(usize::MAX);
        drain::routes(&mut self.local);
        #[cfg(target_os = "linux")]
        let result = self.try_stop_native();
        #[cfg(target_os = "macos")]
        let result = self.try_reap_native();
        if let Err(cause) = result {
            recovery::terminate(cause);
        }
        self.local.flights.finish();
    }

    pub(in crate::driver::life) fn suspend_native(&mut self) {
        self.resuming = true;
        self.stop_native();
    }

    pub(in crate::driver::life) fn reap_native(&mut self) {
        native::Access::new(&mut self.local).reclaim(usize::MAX);
        drain::routes(&mut self.local);
        if let Err(cause) = self.try_reap_native() {
            recovery::terminate(cause);
        }
        self.local.flights.finish();
    }

    pub(in crate::driver::life) fn resume_native(&mut self) {
        native::Access::new(&mut self.local).reclaim(usize::MAX);
        drain::routes(&mut self.local);
        #[cfg(target_os = "linux")]
        let result = self.try_resume_native();
        #[cfg(target_os = "macos")]
        let result = self.try_reap_native();
        if let Err(cause) = result {
            recovery::terminate(cause);
        }
        self.resuming = false;
    }
}
