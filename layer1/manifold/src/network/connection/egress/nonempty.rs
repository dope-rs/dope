use o3::base::Either;
use std::marker::PhantomData;
use dope_core::io::transfer;
use o3::buffer::resident::{self, bound};
use o3::mem::Rejected;
use dope_net::link::egress::{Charge, Geometry, Resident, ResidentSize, WireBytes, data};

#[derive(Debug)]
pub struct NonEmpty<B, G: bound::Bound = bound::Unbounded> {
    value: B,
    len: transfer::NonZero,
    resident: Resident,
    bound: PhantomData<fn() -> G>,
}

impl<B> NonEmpty<B> {
    pub fn try_new<'d>(value: B) -> Result<Self, Rejected<B, dope_net::link::egress::load::Error>>
    where B: data::raw::Payload<'d> {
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
    pub(in crate) const fn new(value: B, len: transfer::NonZero, resident: Resident) -> Self {
        Self { value, len, resident, bound: PhantomData }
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

    pub const fn as_inner(&self) -> &B { &self.value }
    pub fn into_inner(self) -> B { self.value }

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

impl<'d> NonEmpty<resident::Shared<'d>> {
    pub fn from_array<const N: usize>(bytes: &'d [u8; N]) -> Self {
        Self::new(
            resident::Shared::from(bytes.as_slice()),
            transfer::NonZero::fixed_size::<N>(),
            Resident::ZERO,
        )
    }
}

impl<L, R, G: bound::Bound> NonEmpty<Either<L, R>, G> {
    pub fn split(self) -> Either<NonEmpty<L, G>, NonEmpty<R, G>> {
        match self.value {
            Either::Left(value) =>
                Either::Left(NonEmpty::new(value, self.len, self.resident)),
            Either::Right(value) =>
                Either::Right(NonEmpty::new(value, self.len, self.resident)),
        }
    }
}
