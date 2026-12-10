use dope_core::dope_sys::io::reactor::event::kind;
use dope_core::{
    driver::{self, result, retained::flight, route},
    io::{
        socket::{self, msg},
        transfer,
    },
};
use o3::base::num::bounded;

use crate::network::wire::send::{Complete, Store};
use std::marker::PhantomData;

#[repr(transparent)]
pub struct Output<'a, S> {
    view: transfer::View<'a, true>,
    store: PhantomData<&'a S>,
}

impl<'a, S: Store> Output<'a, S> {
    /// # Safety
    /// The view covers the exact output of the store loaned by this completion.
    pub unsafe fn new(view: transfer::View<'a, true>) -> Self {
        Self {
            view,
            store: PhantomData,
        }
    }

    pub(in crate::network::wire) fn complete(done: Complete<'a, S>) -> Option<Self> {
        let view = S::consume(done).view().nonempty()?;
        Some(Self {
            view,
            store: PhantomData,
        })
    }

    pub(in crate::network) fn into_view(self) -> transfer::View<'a, true> {
        self.view
    }
}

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
        fd: &impl socket::raw::Endpoint<'d>,
        target: route::Target<'d, Tag>,
        slots: &flight::raw::Slots<'d, Tag>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Option<socket::raw::Submitted<'d>>, result::SubmitError>;
}

impl<'a, 'bytes: 'a, const NONEMPTY: bool> Payload<'a> for transfer::View<'bytes, NONEMPTY> {
    unsafe fn submit<'d: 'a, Tag: route::Tag + route::Select<kind::Send>>(
        self,
        fd: &impl socket::raw::Endpoint<'d>,
        target: route::Target<'d, Tag>,
        slots: &flight::raw::Slots<'d, Tag>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Option<socket::raw::Submitted<'d>>, result::SubmitError> {
        let Some(bytes) = self.nonzero() else {
            return Ok(None);
        };
        // SAFETY: the caller retains the exact bytes and descriptor authority
        // through the terminal completion represented by the returned flight.
        let flight = unsafe { fd.submit_send(driver, slots, target, self) }?;
        Ok(Some(socket::raw::Submitted {
            remaining: bytes,
            flight,
        }))
    }
}

impl<'a, 'bytes: 'a, const N: usize> Payload<'a> for msg::Vectored<'bytes, N> {
    unsafe fn submit<'d: 'a, Tag: route::Tag + route::Select<kind::Send>>(
        self,
        fd: &impl socket::raw::Endpoint<'d>,
        target: route::Target<'d, Tag>,
        slots: &flight::raw::Slots<'d, Tag>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Option<socket::raw::Submitted<'d>>, result::SubmitError> {
        let Some(bytes) = self.bytes().nonzero() else {
            return Ok(None);
        };
        // SAFETY: the caller retains the exact message graph, payload and
        // descriptor authority through terminal completion or quiescence.
        let flight = unsafe {
            match self.contiguous() {
                Some(view) => fd.submit_send(driver, slots, target, view),
                None => fd.submit_msg(driver, slots, target, self.into_message()),
            }
        }?;
        Ok(Some(socket::raw::Submitted {
            remaining: bytes,
            flight,
        }))
    }
}
