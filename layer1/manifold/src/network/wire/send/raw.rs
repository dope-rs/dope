use dope_core::dope_sys::io::reactor::event::kind;
use dope_core::{
    driver::{self, result, retained::flight, route},
    io::{fd::handles, socket::msg, transfer},
};
use o3::base::{Either, num::bounded};

use crate::network::wire::send::{self, Submitted};

pub(super) fn credit(total: transfer::Len, left: usize) -> transfer::Len {
    // SAFETY: the private source cursor only advances within its admitted total.
    unsafe { bounded::raw::U32::from_proven((total.into_raw() - left) as u32) }.into()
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
        slots: &flight::raw::Slots<'d, Tag>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Option<Submitted<'d>>, result::SubmitError>;
}

impl<'a> Payload<'a> for send::Empty {
    unsafe fn submit<'d: 'a, Tag: route::Tag + route::Select<kind::Send>>(
        self,
        _: &handles::Descriptor<'d>,
        _: route::Target<'d, Tag>,
        _: &flight::raw::Slots<'d, Tag>,
        _: &mut driver::Local<'d>,
    ) -> Result<Option<Submitted<'d>>, result::SubmitError> {
        Ok(None)
    }
}

impl<'a, 'bytes: 'a> Payload<'a> for transfer::View<'bytes> {
    unsafe fn submit<'d: 'a, Tag: route::Tag + route::Select<kind::Send>>(
        self,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, Tag>,
        slots: &flight::raw::Slots<'d, Tag>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Option<Submitted<'d>>, result::SubmitError> {
        let Some(bytes) = self.len().nonzero() else {
            return Ok(None);
        };
        // SAFETY: the caller retains the exact bytes and descriptor authority
        // through the terminal completion represented by the returned flight.
        let flight = unsafe { slots.try_send(driver, fd, self, target) }?;
        Ok(Some(Submitted { bytes, flight }))
    }
}

impl<'a, 'bytes: 'a, const N: usize> Payload<'a> for msg::Vectored<'bytes, N> {
    unsafe fn submit<'d: 'a, Tag: route::Tag + route::Select<kind::Send>>(
        self,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, Tag>,
        slots: &flight::raw::Slots<'d, Tag>,
        driver: &mut driver::Local<'d>,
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
        slots: &flight::raw::Slots<'d, Tag>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Option<Submitted<'d>>, result::SubmitError> {
        // SAFETY: the active branch retains the exact graph covered by the
        // caller's submission contract; selecting it changes no addresses.
        match self {
            Self::Left(data) => unsafe { data.submit(fd, target, slots, driver) },
            Self::Right(data) => unsafe { data.submit(fd, target, slots, driver) },
        }
    }
}
