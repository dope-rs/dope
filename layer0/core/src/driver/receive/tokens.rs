use std::mem;

use dope_sys::{engine::Buffer, memory::buffer, table::permit::Queue as _};
#[cfg(target_os = "macos")]
use o3::buffer::bytes::bounded;
use o3::buffer::storage::provided;
#[cfg(target_os = "linux")]
use o3::{buffer::storage::provided::{native, view}, mem::slot};

#[cfg(target_os = "macos")]
use crate::io::transfer;
use crate::{
    Engine, driver,
    driver::route,
};

struct Provided;

/// One storage buffer selected by the kernel for this live driver.
#[must_use = "a selected buffer must be delivered or returned"]
#[repr(transparent)]
pub(crate) struct Token<'d, T = <Engine as Buffer>::Token> {
    native: T,
    driver: route::Brand<'d, Provided>,
}

impl<'d, T> Token<'d, T> {
    #[cfg(target_os = "macos")]
    pub(crate) fn received(native: T, driver: driver::Reference<'d>) -> Self {
        Self {
            native,
            driver: route::Brand::new(driver.brand),
        }
    }
}

#[cfg(target_os = "macos")]
impl<'d> Token<'d> {
    pub(crate) fn release(self, local: &mut driver::Local<'d>) {
        // SAFETY: Root::enter pairs the sole branded Local with its native loan.
        // Native completion issues from that Local; consuming decode and completion
        // preserve the brand, so this unprojected slot returns to its issuer.
        unsafe { buffer::raw::Release::release(&mut *local.backend, self.native) };
        if let Ok(permit) = crate::Permits::try_acquire() {
            let driver = local.driver;
            super::Proof::release(&permit, driver.exhausted(), driver);
        }
    }
}

#[cfg(target_os = "linux")]
impl<'d> Token<'d, native::raw::Pending<'d, driver::Shared>> {
    pub(crate) unsafe fn select(
        driver: driver::Reference<'d>,
        bid: u16,
    ) -> Result<Self, native::raw::Index> {
        // SAFETY: this original CQ issued the fresh BID for this exact driver.
        let native = unsafe { driver.owners().select(bid) }?;
        Ok(Self {
            native,
            driver: route::Brand::new(driver.brand),
        })
    }

    pub(crate) fn release(self, local: &mut driver::Local<'d>) {
        // SAFETY: the same CQ selection and Local retain the issuing driver.
        unsafe { buffer::raw::Release::release(&mut *local.backend, self.native.into_index()) };
        if let Ok(permit) = crate::Permits::try_acquire() {
            let driver = local.driver;
            super::Proof::release(&permit, driver.exhausted(), driver);
        }
    }

    pub(crate) unsafe fn publish<'event>(
        self,
        bid: u16,
        len: usize,
        output: slot::raw::Vacant<'event, provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, ()>>>,
    ) -> Result<slot::Occupied<'event, provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, ()>>>, (Self, view::LengthError)>
    {
        // SAFETY: Envelope preserves the original flags and this selected entry.
        match unsafe { self.native.publish(bid, len, output) } {
            Ok(output) => Ok(output),
            Err((native, cause)) => Err((
                Self {
                    native,
                    driver: self.driver,
                },
                cause,
            )),
        }
    }
}

#[cfg(target_os = "macos")]
impl<'d, T: Into<<Engine as Buffer>::Token>> Token<'d, T> {
    pub(crate) fn len(&self) -> usize
    where
        T: dope_sys::Buffer,
    {
        self.native.len()
    }

    pub(crate) fn bind(self, vacant: Vacant<'d>) -> bounded::Value<provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, ()>>> {
        use o3::buffer;

        // SAFETY: Token and Vacant retain the same driver brand and native context.
        // The completed token uniquely owns its initialized prefix, whose length
        // was admitted against the unchanged receive layout before this binding.
        let buffer = unsafe { buffer::raw::Fixed::insert(vacant, self.native.into()) };
        // SAFETY: the completed native owner retains its ABI-bounded prefix.
        let proof = unsafe { bounded::raw::Input::new(buffer) };
        bounded::Value::from_raw(proof)
    }
}

const _: () = {
    assert!(mem::size_of::<Token<'static>>() == mem::size_of::<<Engine as Buffer>::Token>());
    assert!(mem::align_of::<Token<'static>>() == mem::align_of::<<Engine as Buffer>::Token>());
    assert!(
        mem::size_of::<Option<Token<'static>>>()
            == mem::size_of::<Option<<Engine as Buffer>::Token>>()
    );
    #[cfg(target_os = "macos")]
    assert!(mem::size_of::<Vacant<'static>>() == 2 * mem::size_of::<usize>());
};

#[cfg(target_os = "macos")]
impl<'d, T: buffer::raw::Pending<Extent = transfer::Extent>> buffer::raw::Pending for Token<'d, T> {
    type Extent = transfer::Extent;
    type Complete = Token<'d, T::Complete>;

    fn try_complete(
        self,
        len: transfer::Len,
    ) -> Result<Self::Complete, (Self, transfer::Len, transfer::NonZero)> {
        match self.native.try_complete(len) {
            Ok(native) => Ok(Token {
                native,
                driver: self.driver,
            }),
            Err((native, actual, capacity)) => Err((
                Self {
                    native,
                    driver: self.driver,
                },
                actual,
                capacity,
            )),
        }
    }
}

/// The fixed vacancy already retains its source arena's invariant lifetime.
#[cfg(target_os = "macos")]
type Vacant<'d> =
    provided::raw::Vacant<'d, <Engine as Buffer>::Token, (), &'d driver::Shared>;
