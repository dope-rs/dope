use dope_core::io::transfer;
use o3::{
    base::{Zero, num::bounded::Overflow},
    buffer::{
        Residency,
        bytes::bounded,
        hold, pool,
        segments::{assembly, scatter},
        storage,
        write::consume::Consume as _,
    },
};

use crate::link::egress::{self, data, data::Payload};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Prefix(Overflow<{ bounded::MAX as u32 }>),
    Body(Overflow<{ bounded::MAX as u32 }>),
    Wire(Overflow<{ bounded::MAX as u32 }>),
    Empty(Zero),
    PrefixResident(egress::ResidentOut),
    BodyResident(egress::ResidentOut),
    Resident(assembly::Overflow<egress::Resident>),
}

/// Initial validation retains both owners and the exact failing component.
pub struct Rejected<C> {
    parts: (pool::Cursor, C),
    cause: Error,
}

impl<C> Rejected<C> {
    pub fn into_parts(self) -> (pool::Cursor, C, Error) {
        let (prefix, body) = self.parts;
        (prefix, body, self.cause)
    }
}

pub struct Source<C: scatter::Member> {
    prefix: pool::Cursor,
    body: scatter::Tail<C>,
}

impl<C: scatter::Member> Source<C> {
    fn geometry<'d>(
        &self,
        left: transfer::Len,
        right: transfer::Len,
    ) -> Result<egress::Geometry, Error>
    where
        C::Held: Payload<'d>,
    {
        let wire = left.checked_add(right).map_err(Error::Wire)?;
        let wire = transfer::NonZero::try_from(wire).map_err(Error::Empty)?;
        let left =
            egress::Resident::try_from(self.prefix.resident()).map_err(Error::PrefixResident)?;
        let right =
            egress::Resident::try_from(self.body.get().retained()).map_err(Error::BodyResident)?;
        let resident = left.checked_add(right).map_err(Error::Resident)?;
        Ok(egress::Geometry::new(wire, resident))
    }

    pub fn try_new<'d>(
        prefix: pool::Cursor,
        body: C,
    ) -> Result<(Self, egress::Geometry), Rejected<C>>
    where
        C::Held: Payload<'d>,
    {
        let left = match transfer::Len::try_new(prefix.remaining()) {
            Ok(len) => len,
            Err(cause) => {
                return Err(Rejected {
                    parts: (prefix, body),
                    cause: Error::Prefix(cause),
                });
            }
        };
        let (body, right) = match scatter::Tail::try_new(body) {
            Ok(value) => value,
            Err(rejected) => {
                let (body, cause) = rejected.into_parts();
                return Err(Rejected {
                    parts: (prefix, body),
                    cause: Error::Body(cause),
                });
            }
        };
        let source = Self { prefix, body };
        match source.geometry(left, right.into()) {
            Ok(geometry) => Ok((source, geometry)),
            Err(cause) => Err(Rejected {
                parts: source.into_parts(),
                cause,
            }),
        }
    }

    pub fn into_parts(self) -> (pool::Cursor, C) {
        (self.prefix, C::restore(self.body))
    }
}

const _: () = assert!(
    size_of::<Source<storage::Shared>>()
        == size_of::<pool::Cursor>() + size_of::<storage::Shared>()
);

impl<'d, C: scatter::Member> data::Sealed<'d> for Source<C> where C::Held: Payload<'d> {}

impl<'d, C: scatter::Member> Payload<'d> for Source<C>
where
    C::Held: Payload<'d>,
{
    type Cursor<'a>
        = scatter::Pair<'a, C::Cursor<'a>>
    where
        Self: 'a;

    fn len(&self) -> usize {
        self.prefix.remaining() + self.body.get().len()
    }

    fn measure<const WIRE: bool>(&self) -> (usize, hold::Charge) {
        let prefix = self.prefix.remaining();
        let (wire, body) = self.body.get().measure::<WIRE>();
        let charge = hold::Charge::from_commit(
            prefix + body.logical,
            self.prefix.resident() + body.resident,
            1 + body.owners,
        );
        (if WIRE { prefix + wire } else { 0 }, charge)
    }

    fn extent<const WIRE: bool>(&self) -> egress::Charge {
        let body = self.body.get().extent::<WIRE>();
        let wire = if WIRE {
            self.prefix.remaining() + body.bytes().get()
        } else {
            0
        };
        egress::Charge::new(
            egress::WireBytes::new(wire),
            egress::ResidentSize::new(self.prefix.resident() + body.resident().get()),
        )
    }

    fn resume(&self, offset: data::Offset) -> Option<Self::Cursor<'_>> {
        let (prefix, offset) = offset.split_prefix(self.prefix.as_ref());
        C::pair(&self.body, prefix, offset.get())
    }
}
