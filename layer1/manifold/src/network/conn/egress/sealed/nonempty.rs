use crate::network::conn::egress::{Cause, Failure};
use dope_core::io::transfer;
use dope_net::link::egress::{
    Charge, Geometry, Resident, ResidentSize, WireBytes, data, data::pair, load,
};
use o3::{
    base::Zero,
    buffer::{
        pool,
        resident::{self, bound},
        segments::scatter,
        storage::Shared,
        write::consume,
    },
    mem::{self, Rejected},
};
use std::{marker::PhantomData, mem::MaybeUninit};

#[derive(Debug)]
pub struct NonEmpty<B, G: bound::Bound = bound::Unbounded> {
    value: B,
    geometry: Geometry,
    bound: PhantomData<fn() -> G>,
}

impl<B> NonEmpty<B> {
    pub fn try_new<'d>(value: B) -> Result<Self, Rejected<B, load::Error>>
    where
        B: data::Payload<'d>,
    {
        match value.extent::<true>().try_geometry() {
            Ok(geometry) => Ok(Self::new(value, geometry)),
            Err(cause) => Err(Rejected::new(value, cause)),
        }
    }
}

impl<C: scatter::Member> NonEmpty<pair::Source<C>> {
    pub fn try_pair<'d>(prefix: pool::Cursor, body: C) -> Result<Self, pair::Rejected<C>>
    where
        C::Held: data::Payload<'d>,
    {
        let (source, geometry) = pair::Source::try_new(prefix, body)?;
        Ok(Self::new(source, geometry))
    }
}

const _: () =
    assert!(size_of::<NonEmpty<pair::Source<Shared>>>() == size_of::<pair::Source<Shared>>() + 8);

impl<'a> NonEmpty<&'a [u8]> {
    pub const fn try_slice(bytes: &'a [u8]) -> Result<Self, load::Error> {
        match transfer::Len::try_new(bytes.len()) {
            Ok(len) => match len.nonzero() {
                Some(wire) => Ok(Self::new(bytes, Geometry::new(wire, Resident::ZERO))),
                None => Err(load::Error::Empty(Zero)),
            },
            Err(cause) => Err(load::Error::Transfer(cause)),
        }
    }

    pub const fn fixed<const N: usize>(bytes: &'a [u8; N]) -> Self {
        let wire = transfer::NonZero::fixed_size::<N>();
        Self::new(bytes, Geometry::new(wire, Resident::ZERO))
    }

    pub const fn borrowed<B>(self) -> NonEmpty<data::Body<'a, B>> {
        NonEmpty::new(data::Body::Borrowed(self.value), self.geometry)
    }

    pub fn try_copy(
        self,
        pool: &pool::Pool,
    ) -> Result<Option<NonEmpty<pool::Span>>, consume::Error> {
        let Some(span) = pool.try_copy_mut(self.value)? else {
            return Ok(None);
        };
        let resident = Resident::new(span.capacity().get());
        let geometry = Geometry::new(self.geometry.wire(), resident);
        Ok(Some(NonEmpty::new(span, geometry)))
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
        B: data::Payload<'d>,
    {
        let charge = value.extent::<true>();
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

    pub fn owned<'d>(self) -> NonEmpty<data::Body<'d, B>, G> {
        NonEmpty::new(data::Body::Owned(self.value), self.geometry)
    }

    pub fn with_return<R: mem::Return<Item = B>>(self, sink: R) -> NonEmpty<data::Frame<R>, G> {
        NonEmpty::new(data::Frame::new(self.value, sink), self.geometry)
    }

    pub fn convert<T>(self) -> NonEmpty<T, G>
    where
        B: mem::raw::Convert<T>,
    {
        NonEmpty::new(mem::raw::Convert::<T>::into(self.value), self.geometry)
    }

    pub fn into_inner(self) -> B {
        self.value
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

impl<B> From<NonEmpty<B>> for (B, MaybeUninit<()>) {
    fn from(load: NonEmpty<B>) -> Self {
        (load.value, MaybeUninit::new(()))
    }
}
