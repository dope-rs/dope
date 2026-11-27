use std::marker;

use dope_sys::Errno;
use o3::base::cell::region;

use crate::{
    driver::{
        self,
        life::{Final, native::resolver::Resolver},
        receive::credit,
        route,
        route::kind,
        schedule::clock,
    },
    io::{
        self,
        event::{batch::Flow, net::recv},
        transfer,
    },
};

/// Post-quiescence access to driver resource finalization.
///
/// File-table mutation is deliberately absent: descriptors remain affine
/// fields of their owner and are reclaimed only after that owner is dropped.
///
#[must_use]
pub struct Finish<'a, 'd, Report> {
    last: Resolver<'a, 'd, Report, Final>,
    forced: bool,
    disarm: Option<Errno>,
}

impl<'a, 'd, Report: io::Report> Finish<'a, 'd, Report> {
    pub(super) fn new(last: Resolver<'a, 'd, Report, Final>, forced: bool) -> Self {
        Self {
            last,
            forced,
            disarm: None,
        }
    }

    pub(super) fn resume(self) {
        self.last.resume();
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

    /// Returns the first timer-disarm failure; this does not prove timer deletion.
    pub fn disarm_error(&self) -> Option<Errno> {
        self.disarm
    }

    /// Monotonic authority captured for the exact turn that reached finalization.
    pub fn clock<'f>(&'f self) -> clock::Clock<'f, 'd> {
        self.last.lifecycle.driver_ref().clock()
    }

    /// Returns an observed receive to its quiescent driver and reports its result.
    pub fn reclaim(&mut self, done: recv::Data<'d, impl driver::route::Selection>) {
        self.last.lifecycle.reclaim(done);
    }

    pub fn receive_result(
        &mut self,
        target: route::Erased<'d, kind::Recv, impl route::Selection>,
        flow: Flow,
        result: Result<transfer::Len, Errno>,
    ) {
        self.last.lifecycle.receive_result(target, flow, result);
    }

    /// Region authority paired with this exact post-quiescence proof.
    pub fn region_token<'f>(&'f mut self) -> &'f mut region::Token<region::Identity<'d>> {
        &mut self.last.lifecycle.local.region.0
    }

    pub fn regions(
        &mut self,
    ) -> &mut (
        region::Token<region::Identity<'d>>,
        region::Token<region::Identity<'d, 1>>,
    ) {
        &mut self.last.lifecycle.local.region
    }

    pub fn state_token<'f>(&'f mut self) -> &'f mut region::Token<region::Identity<'d, 1>> {
        &mut self.last.lifecycle.local.region.1
    }

    pub(in crate::driver) fn brand(&self) -> driver::Invariant<'d> {
        self.last.lifecycle.driver_ref().brand
    }

    /// Binds retained-credit finalization to this exact quiescent turn.
    pub fn credit<'f>(&'f mut self) -> Credit<'f, 'd> {
        Credit::new(self.brand())
    }
}

const _: () = {
    assert!(
        std::mem::size_of::<Finish<'static, 'static, ()>>()
            == std::mem::size_of::<(Resolver<'static, 'static, (), Final>, bool)>()
    );
};

/// Quiescent authority over one retained-credit owner.
#[repr(transparent)]
pub struct Credit<'a, 'd> {
    borrow: marker::PhantomData<(&'a mut (), driver::Invariant<'d>)>,
}

impl<'a, 'd> Credit<'a, 'd> {
    const fn new(_brand: driver::Invariant<'d>) -> Self {
        Self {
            borrow: marker::PhantomData,
        }
    }

    /// Detaches every slot proved active by the quiescent storage borrow.
    pub fn detach(self, storage: &credit::Storage<'d>) {
        for slot in storage.entries.iter() {
            slot.detach();
        }
    }
}

const _: () = {
    assert!(std::mem::size_of::<Credit<'static, 'static>>() == 0);
};
