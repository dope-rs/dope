use o3::buffer::storage;
use dope_core::io::transfer;
use dope_net::link::egress::{Charge, Geometry, Resident, ResidentSize, WireBytes, data};
use o3::base::Either;
use o3::buffer::resident::{self, bound};
use o3::mem::Rejected;
use std::{marker::PhantomData, mem::MaybeUninit, ptr};

#[derive(Debug)]
pub struct NonEmpty<B, G: bound::Bound = bound::Unbounded> {
    value: B,
    len: transfer::NonZero,
    resident: Resident,
    bound: PhantomData<fn() -> G>,
}

impl<B> NonEmpty<B> {
    pub fn try_new<'d>(value: B) -> Result<Self, Rejected<B, dope_net::link::egress::load::Error>>
    where
        B: data::raw::Payload<'d>,
    {
        match Charge::of(&value).try_geometry() {
            Ok(geometry) => Ok(Self::new(value, geometry.wire(), geometry.resident())),
            Err(cause) => Err(Rejected::new(value, cause)),
        }
    }

    pub fn try_bound<G: bound::Bound>(
        self,
    ) -> Result<NonEmpty<B, G>, Rejected<Self, ResidentSize>> {
        if let bound::Limit::AtMost(maximum, _) = G::LIMIT
            && ResidentSize::from(self.resident).is_excess(maximum)
        {
            return Err(Rejected::new(self, ResidentSize::new(maximum)));
        }
        Ok(NonEmpty::new(self.value, self.len, self.resident))
    }
}

impl<B, G: bound::Bound> NonEmpty<B, G> {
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

impl<'d> NonEmpty<storage::Shared<resident::State<'d>>> {
    pub fn from_array<const N: usize>(bytes: &'d [u8; N]) -> Self {
        Self::new(
            storage::Shared::<resident::State<'_>>::from(bytes.as_slice()),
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
unsafe impl<B, T, G: bound::Bound> o3::mem::raw::Convert<NonEmpty<T, G>, 1> for NonEmpty<B, G>
where
    B: o3::mem::raw::Convert<T>,
{
    fn into(self) -> NonEmpty<T, G> {
        NonEmpty::new(
            o3::mem::raw::Convert::<T>::into(self.value),
            self.len,
            self.resident,
        )
    }
}

// SAFETY: The same payload, range, resident capacity, and lifetimes are preserved.
unsafe impl<B, G: bound::Bound> o3::mem::raw::Convert<(B, MaybeUninit<()>)> for NonEmpty<B, G> {
    fn into(self) -> (B, MaybeUninit<()>) {
        (self.value, MaybeUninit::new(()))
    }

    unsafe fn take_into(source: *mut Self, destination: &mut MaybeUninit<(B, MaybeUninit<()>)>) {
        // The other source fields need no destruction; the target's second field
        // is already valid as uninitialized MaybeUninit<()>.
        unsafe {
            ptr::copy_nonoverlapping(
                ptr::addr_of!((*source).value),
                ptr::addr_of_mut!((*destination.as_mut_ptr()).0),
                1,
            );
        }
    }
}
