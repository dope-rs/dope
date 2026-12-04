use dope_core::io::transfer;
use dope_net::link::egress::load;
use dope_net::link::egress::{
    Charge, Geometry, Resident, ResidentSize, WireBytes, WireError, data,
};
use o3::base::Either;
use o3::buffer::resident::{self, bound};
use o3::buffer::storage::Shared;
use o3::mem;
use o3::mem::Rejected;
use reserve::{error::Full, exact};
use std::{marker::PhantomData, mem::MaybeUninit, ptr};

pub mod credit;
pub mod exec;
pub mod metadata;
pub mod pair;
pub mod reserve;
mod seal;
pub(crate) mod storage;

pub(crate) use seal::Seal;

pub(crate) const IOV_CAP: usize = 32;

/// Exact drain state of one connection's admitted egress.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Pending {
    Absent,
    Present,
}

const _: () = {
    assert!(std::mem::size_of::<Pending>() == std::mem::size_of::<bool>());
    assert!(std::mem::align_of::<Pending>() == std::mem::align_of::<bool>());
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cleared {
    /// The lane is empty and may be reused.
    Done,
    /// Retained entries remain, but this turn admitted no more cleanup work.
    Retry,
    /// A kernel flight still retains the lane.
    Waiting,
}

/// Immutable wire lengths or no weight accounting.
pub trait Weight: Seal + Copy + Default {
    fn counter(&mut self) -> Option<&mut usize>;

    fn refund(&mut self, wire: transfer::NonZero) {
        if let Some(total) = self.counter() {
            *total = total.wrapping_sub(wire.into_nonzero().get() as usize);
        }
    }
}

impl Weight for usize {
    fn counter(&mut self) -> Option<&mut usize> {
        Some(self)
    }
}

impl Weight for () {
    fn counter(&mut self) -> Option<&mut usize> {
        None
    }
}

pub enum Failure {
    Capacity(Reject),
    Mismatch(Cause),
    Reserve(exact::Failure),
    Bound { charge: Charge, maximum: usize },
}

#[derive(Debug)]
pub enum Cause {
    Payload(load::Error),
    Wire(WireError),
}

#[derive(Debug)]
pub enum Reject {
    Geometry(Full),
    Header,
}

#[derive(Debug)]
pub struct NonEmpty<B, G: bound::Bound = bound::Unbounded> {
    value: B,
    len: transfer::NonZero,
    resident: Resident,
    bound: PhantomData<fn() -> G>,
}

impl<B> NonEmpty<B> {
    pub fn try_new<'d>(value: B) -> Result<Self, Rejected<B, load::Error>>
    where
        B: data::raw::Payload<'d>,
    {
        match Charge::of(&value).try_geometry() {
            Ok(geometry) => Ok(Self::new(value, geometry.wire(), geometry.resident())),
            Err(cause) => Err(Rejected::new(value, cause)),
        }
    }
}

impl<B, G: bound::Bound> NonEmpty<B, G> {
    pub fn try_bound<'d>(value: B) -> Result<Self, Rejected<B, Failure>>
    where
        B: data::raw::Payload<'d>,
    {
        let charge = Charge::of(&value);
        if let bound::Limit::AtMost(maximum, _) = G::LIMIT
            && charge.resident().get() > maximum
        {
            return Err(Rejected::new(value, Failure::Bound { charge, maximum }));
        }
        match charge.try_geometry() {
            Ok(geometry) => Ok(Self::new(value, geometry.wire(), geometry.resident())),
            Err(cause) => Err(Rejected::new(
                value,
                Failure::Mismatch(Cause::Payload(cause)),
            )),
        }
    }

    pub(crate) const fn new(value: B, len: transfer::NonZero, resident: Resident) -> Self {
        Self {
            value,
            len,
            resident,
            bound: PhantomData,
        }
    }

    pub fn charge(&self) -> Charge {
        Charge::new(
            WireBytes::from(transfer::Len::from_nonzero(self.len)),
            ResidentSize::from(self.resident),
        )
    }

    pub const fn geometry(&self) -> Geometry {
        Geometry::new(self.len, self.resident)
    }

    pub const fn as_inner(&self) -> &B {
        &self.value
    }
    pub fn into_inner(self) -> B {
        self.value
    }

    pub fn into_unbound(self) -> NonEmpty<B> {
        NonEmpty::new(self.value, self.len, self.resident)
    }

    pub fn into_left<R>(self) -> NonEmpty<Either<B, R>, G> {
        NonEmpty::new(Either::Left(self.value), self.len, self.resident)
    }

    pub fn into_right<L>(self) -> NonEmpty<Either<L, B>, G> {
        NonEmpty::new(Either::Right(self.value), self.len, self.resident)
    }
}

impl<'d, G: bound::Bound> NonEmpty<Shared<resident::State<'d>>, G> {
    pub fn from_array<const N: usize>(bytes: &'d [u8; N]) -> Self {
        Self::new(
            Shared::<resident::State<'_>>::from(bytes.as_slice()),
            transfer::NonZero::fixed_size::<N>(),
            Resident::ZERO,
        )
    }
}

impl<L, R, G: bound::Bound> NonEmpty<Either<L, R>, G> {
    pub fn split(self) -> Either<NonEmpty<L, G>, NonEmpty<R, G>> {
        match self.value {
            Either::Left(value) => Either::Left(NonEmpty::new(value, self.len, self.resident)),
            Either::Right(value) => Either::Right(NonEmpty::new(value, self.len, self.resident)),
        }
    }
}

// SAFETY: Convert preserves the same owner, range, resident capacity, and lifetimes.
// The admitted length, resident charge, and static bound remain unchanged.
unsafe impl<B, T, G: bound::Bound> mem::raw::Convert<NonEmpty<T, G>, 1> for NonEmpty<B, G>
where
    B: mem::raw::Convert<T>,
{
    fn into(self) -> NonEmpty<T, G> {
        NonEmpty::new(
            mem::raw::Convert::<T>::into(self.value),
            self.len,
            self.resident,
        )
    }
}

// SAFETY: The same payload, range, resident capacity, and lifetimes are preserved.
unsafe impl<B, G: bound::Bound> mem::raw::Convert<(B, MaybeUninit<()>)> for NonEmpty<B, G> {
    fn into(self) -> (B, MaybeUninit<()>) {
        (self.value, MaybeUninit::new(()))
    }

    unsafe fn take_into(source: *mut Self, target: &mut MaybeUninit<(B, MaybeUninit<()>)>) {
        unsafe {
            ptr::copy_nonoverlapping(
                ptr::addr_of!((*source).value),
                ptr::addr_of_mut!((*target.as_mut_ptr()).0),
                1,
            );
        }
    }
}
