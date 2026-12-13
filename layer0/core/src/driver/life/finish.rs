use dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{self, Reclaimed, kind},
};
use std::{marker, mem};

use dope_sys::Errno;
use o3::{base::cell::region, mem::Lease};

use crate::{
    Reported,
    driver::{
        self,
        life::{Failure, Lifecycle},
        receive::credit,
        retained::flight,
        route,
        schedule::clock,
    },
    io::transfer,
};

/// Post-quiescence access to driver resource finalization.
#[must_use]
pub struct Finish<'a, 'd, Report> {
    driver: driver::Reference<'d>,
    region: &'a mut crate::Regions<'d>,
    report: &'a mut Report,
    stopped: flight::Stopped<'a, 'd>,
    forced: bool,
    disarm: Option<Errno>,
}

impl<'a, 'd, Report: event::Report<Event = Reported>> Finish<'a, 'd, Report> {
    pub(super) fn try_new(
        life: &'a mut Lifecycle<'d, Report>,
        forced: bool,
    ) -> Result<Self, Failure> {
        let proof = life.try_stop::<true>()?;
        Ok(Self {
            driver: life.local.driver,
            region: &mut life.local.region,
            report: life.report,
            stopped: life.local.flights.stop(proof),
            forced,
            disarm: None,
        })
    }

    /// Returns whether cooperative draining ended before owner quiescence. The
    /// backend is already fully quiesced in either case.
    pub fn is_forced(&self) -> bool {
        self.forced
    }

    /// Records the first native timer-disarm failure while finalization continues.
    pub fn fail_disarm(&mut self, cause: Errno) {
        if self.disarm.is_none() {
            self.disarm = Some(cause);
        }
    }

    pub(super) fn disarm(self) -> Ended {
        Ended(self.disarm)
    }

    /// Monotonic authority captured for the exact turn that reached finalization.
    pub fn clock<'f>(&'f self) -> clock::Clock<'f, 'd> {
        self.driver.clock()
    }

    pub fn received(
        &mut self,
        target: route::Erased<'d, kind::Recv, impl route::Selection>,
        flow: Flow,
        result: Result<transfer::Len, Errno>,
    ) {
        self.report.report(Reclaimed::RecvRoute {
            target: target.into_token(),
            result,
            flow,
        });
    }

    pub fn close_error(&mut self, target: route::Target<'d, impl route::Tag>, cause: Errno) {
        self.report.report(Reclaimed::CloseRoute {
            target: target.dispatch().into_token(),
            cause,
        });
    }

    /// Region authority paired with this exact post-quiescence proof.
    pub fn region_token<'f>(&'f mut self) -> &'f mut region::Token<region::Identity<'d>> {
        &mut self.region.0
    }

    pub fn regions(&mut self) -> &mut crate::Regions<'d> {
        self.region
    }

    pub fn state_token<'f>(&'f mut self) -> &'f mut region::Token<region::Identity<'d, 1>> {
        &mut self.region.1
    }

    pub fn split(
        &mut self,
    ) -> (
        &flight::Stopped<'a, 'd>,
        &mut region::Token<region::Identity<'d, 1>>,
    ) {
        (&self.stopped, &mut self.region.1)
    }

    pub(in crate::driver) fn brand(&self) -> driver::Invariant<'d> {
        self.driver.brand
    }

    /// Binds retained-credit finalization to this exact quiescent turn.
    pub fn credit<'f>(&'f mut self) -> Credit<'f, 'd> {
        Credit::new(self.brand())
    }
}

const _: () = {
    assert!(
        mem::size_of::<Finish<'static, 'static, ()>>()
            == mem::size_of::<(
                driver::Reference<'static>,
                &'static mut crate::Regions<'static>,
                &'static mut (),
                bool
            )>()
    );
};

#[must_use]
pub(crate) struct Ended(Option<Errno>);

impl Ended {
    pub(crate) fn complete<'d, Report: event::Report<Event = Reported>>(
        self,
        life: &mut Lifecycle<'d, Report>,
    ) -> Option<Errno> {
        self.try_complete(life)
            .unwrap_or_else(|cause| cause.terminate())
    }

    pub(crate) fn try_complete<'d, Report: event::Report<Event = Reported>>(
        self,
        life: &mut Lifecycle<'d, Report>,
    ) -> Result<Option<Errno>, Failure> {
        life.try_finish::<false, true>()?;
        Ok(self.0)
    }
}

/// Quiescent authority over one retained-credit owner.
#[repr(transparent)]
pub struct Credit<'a, 'd> {
    borrow: marker::PhantomData<(&'a mut (), driver::Invariant<'d>)>,
}

impl<'d> Credit<'_, 'd> {
    const fn new(_brand: driver::Invariant<'d>) -> Self {
        Self {
            borrow: marker::PhantomData,
        }
    }

    /// Detaches every slot proved active by the quiescent storage borrow.
    pub fn detach(self, storage: &Lease<credit::Storage<'d>>) {
        for slot in credit::Slot::iter(storage) {
            slot.detach();
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Credit<'static, 'static>>() == 0);
};
