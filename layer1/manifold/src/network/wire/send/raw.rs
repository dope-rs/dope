use o3::base::Either;
use dope_core::{
    driver::{
        self, result,
        retained::flight,
        route::{self, kind},
    },
    io::{fd::handles, socket::msg, transfer},
};

use crate::network::wire::send::{self, Submitted};

pub(super) fn credit<'a, S: send::Store, I: send::Source<'a>>(
    plan: &send::progress::Plan<'a, S, I>,
) -> transfer::Len {
    // SAFETY: the plan starts at its sealed source's exact transfer length. Its
    // exclusive cursor only advances within that source, so the difference fits.
    unsafe { o3::base::num::bounded::raw::u32(plan.consumed() as u32) }.into()
}

impl<'a> send::Plain<'a> {
    /// Constructs a retained direct-send view.
    /// # Safety
    /// The bytes stay fixed through completion or quiescence.
    pub unsafe fn retain(view: transfer::View<'a>) -> Self {
        Self { view }
    }
}

/// Borrowed send representation with an exact bounded byte count.
/// Retaining its addresses past this borrow requires the raw submission contract.
pub trait Payload<'a> {
    /// # Safety
    /// Retain descriptor authority and the immutable payload/message graph at
    /// fixed addresses through completion or quiescence.
    unsafe fn submit<'d: 'a, Tag: route::Tag + route::Select<kind::Send>>(
        self,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, Tag>,
        slots: &flight::Slots<'d, Tag>,
        driver: driver::Context<'_, 'd>,
    ) -> Result<Option<Submitted<'d>>, result::SubmitError>;
}

impl<'a> Payload<'a> for send::Empty {
    unsafe fn submit<'d: 'a, Tag: route::Tag + route::Select<kind::Send>>(
        self,
        _: &handles::Descriptor<'d>,
        _: route::Target<'d, Tag>,
        _: &flight::Slots<'d, Tag>,
        _: driver::Context<'_, 'd>,
    ) -> Result<Option<Submitted<'d>>, result::SubmitError> {
        Ok(None)
    }
}

impl<'a, 'bytes: 'a> Payload<'a> for send::Plain<'bytes> {
    unsafe fn submit<'d: 'a, Tag: route::Tag + route::Select<kind::Send>>(
        self,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, Tag>,
        slots: &flight::Slots<'d, Tag>,
        driver: driver::Context<'_, 'd>,
    ) -> Result<Option<Submitted<'d>>, result::SubmitError> {
        let Some(bytes) = self.view.len().nonzero() else {
            return Ok(None);
        };
        // SAFETY: the caller retains the exact bytes and descriptor authority
        // through the terminal completion represented by the returned flight.
        let flight = unsafe { slots.try_send(driver, fd, self.view, target) }?;
        Ok(Some(Submitted { bytes, flight }))
    }
}

impl<'a, 'bytes: 'a, const N: usize> Payload<'a> for msg::Vectored<'bytes, N> {
    unsafe fn submit<'d: 'a, Tag: route::Tag + route::Select<kind::Send>>(
        self,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, Tag>,
        slots: &flight::Slots<'d, Tag>,
        driver: driver::Context<'_, 'd>,
    ) -> Result<Option<Submitted<'d>>, result::SubmitError> {
        let Some(bytes) = self.bytes().nonzero() else {
            return Ok(None);
        };
        // SAFETY: the caller retains the exact message graph, payload and
        // descriptor authority through terminal completion or quiescence.
        let flight = unsafe {
            match self.contiguous() {
                Some(view) => slots.try_send(driver, fd, view, target),
                None => slots.try_send_msg(driver, fd, self.into_message(), target),
            }
        }?;
        Ok(Some(Submitted { bytes, flight }))
    }
}

impl<'a, L: Payload<'a>, R: Payload<'a>> Payload<'a> for Either<L, R> {
    unsafe fn submit<'d: 'a, Tag: route::Tag + route::Select<kind::Send>>(
        self,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, Tag>,
        slots: &flight::Slots<'d, Tag>,
        driver: driver::Context<'_, 'd>,
    ) -> Result<Option<Submitted<'d>>, result::SubmitError> {
        // SAFETY: the active branch retains the exact graph covered by the
        // caller's submission contract; selecting it changes no addresses.
        match self {
            Self::Left(data) => unsafe { data.submit(fd, target, slots, driver) },
            Self::Right(data) => unsafe { data.submit(fd, target, slots, driver) },
        }
    }
}

pub(crate) fn submit<'a, 'd: 'a, Tag: route::Tag + route::Select<kind::Send>>(
    payload: impl Payload<'a>,
    fd: &handles::Descriptor<'d>,
    target: route::Target<'d, Tag>,
    slots: &flight::Slots<'d, Tag>,
    driver: driver::Context<'_, 'd>,
) -> Result<Option<Submitted<'d>>, result::SubmitError> {
    // SAFETY: the installed pool retains wire and queue storage; direct callers
    // additionally establish the original source graph's retention contract.
    unsafe { payload.submit(fd, target, slots, driver) }
}
