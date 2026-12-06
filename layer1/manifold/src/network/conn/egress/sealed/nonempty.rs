use crate::network::conn::egress::{Cause, Failure};
use dope_core::io::transfer;
use dope_net::link::egress::{Charge, Geometry, Resident, ResidentSize, WireBytes, data, load};
use o3::{
    base::Either,
    buffer::{
        resident::{self, bound},
        storage::Shared,
    },
    mem::{self, Rejected},
};
use std::{marker::PhantomData, mem::MaybeUninit, ptr};

#[derive(Debug)]
pub struct NonEmpty<B, G: bound::Bound = bound::Unbounded> {
    value: B,
    geometry: Geometry,
    bound: PhantomData<fn() -> G>,
}

impl<B> NonEmpty<B> {
    pub fn try_new<'d>(value: B) -> Result<Self, Rejected<B, load::Error>>
    where
        B: data::raw::Payload<'d>,
    {
        match Charge::of(&value).try_geometry() {
            Ok(geometry) => Ok(Self::new(value, geometry)),
            Err(cause) => Err(Rejected::new(value, cause)),
        }
    }
}

impl<'a> NonEmpty<&'a [u8]> {
    pub const fn fixed<const N: usize>(bytes: &'a [u8; N]) -> Self {
        let wire = transfer::NonZero::fixed_size::<N>();
        Self::new(bytes, Geometry::new(wire, Resident::ZERO))
    }
}

impl Copy for NonEmpty<&[u8]> {}

impl Clone for NonEmpty<&[u8]> {
    fn clone(&self) -> Self {
        *self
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
            Ok(geometry) => Ok(Self::new(value, geometry)),
            Err(cause) => Err(Rejected::new(
                value,
                Failure::Mismatch(Cause::Payload(cause)),
            )),
        }
    }

    pub(in crate::network::conn::egress) const fn new(value: B, geometry: Geometry) -> Self {
        Self {
            value,
            geometry,
            bound: PhantomData,
        }
    }

    pub fn charge(&self) -> Charge {
        Charge::new(
            WireBytes::from(transfer::Len::from_nonzero(self.geometry.wire())),
            ResidentSize::from(self.geometry.resident()),
        )
    }

    pub const fn geometry(&self) -> Geometry {
        self.geometry
    }

    pub const fn as_inner(&self) -> &B {
        &self.value
    }
    pub fn into_inner(self) -> B {
        self.value
    }

    pub fn into_unbound(self) -> NonEmpty<B> {
        NonEmpty::new(self.value, self.geometry)
    }

    pub fn into_left<R>(self) -> NonEmpty<Either<B, R>, G> {
        NonEmpty::new(Either::Left(self.value), self.geometry)
    }

    pub fn into_right<L>(self) -> NonEmpty<Either<L, B>, G> {
        NonEmpty::new(Either::Right(self.value), self.geometry)
    }
}

impl<'d, G: bound::Bound> NonEmpty<Shared<resident::State<'d>>, G> {
    pub fn from_array<const N: usize>(bytes: &'d [u8; N]) -> Self {
        Self::new(
            Shared::<resident::State<'_>>::from(bytes.as_slice()),
            Geometry::new(transfer::NonZero::fixed_size::<N>(), Resident::ZERO),
        )
    }
}

impl<L, R, G: bound::Bound> NonEmpty<Either<L, R>, G> {
    pub fn split(self) -> Either<NonEmpty<L, G>, NonEmpty<R, G>> {
        match self.value {
            Either::Left(value) => Either::Left(NonEmpty::new(value, self.geometry)),
            Either::Right(value) => Either::Right(NonEmpty::new(value, self.geometry)),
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
        NonEmpty::new(mem::raw::Convert::<T>::into(self.value), self.geometry)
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
