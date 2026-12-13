use std::{convert::Infallible, iter, marker, num::NonZero, ops};

use crate::wire::response::aliases::Chain;
use o3::base::cell::region;

use crate::wire::packet::{self, Bound, Name, Offset, Packet, Part, Read, Record, error, records};

mod expanded;

pub(crate) use expanded::Expanded;

#[derive(Clone, Copy)]
pub(in crate::wire) struct Span<'id> {
    start: Offset,
    length: u16,
    packet: region::Identity<'id>,
}

#[derive(Clone, Copy)]
pub(in crate::wire) struct Checked;

/// Replay mode issued only after the complete immutable traversal succeeds.
#[derive(Clone, Copy)]
pub(in crate::wire) struct Validated;

pub(in crate::wire) trait Mode: Copy {
    type Error;

    fn pointer(packet: Packet<'_>, position: Offset, target: Offset) -> Result<(), Self::Error>;
    fn label(position: Offset, value: u8) -> Result<(), Self::Error>;
    fn prefix(length: usize) -> Result<(), Self::Error>;

    /// Returns exactly `length` initialized packet bytes and their ending offset.
    fn read(field: Field<'_, Self>, length: u16) -> Result<Read<'_>, Self::Error>;
}

impl Mode for Checked {
    type Error = error::Packet;

    fn pointer(packet: Packet<'_>, position: Offset, target: Offset) -> Result<(), Self::Error> {
        if target.get() >= packet.bytes.len() || target >= position {
            return Err(error::Packet::Pointer {
                offset: position.get(),
                target: target.get(),
                length: packet.bytes.len(),
            });
        }
        Ok(())
    }

    fn label(position: Offset, value: u8) -> Result<(), Self::Error> {
        if value & 0xc0 != 0 {
            return Err(error::Packet::Label {
                offset: position.get(),
                value,
            });
        }
        Ok(())
    }

    fn prefix(length: usize) -> Result<(), Self::Error> {
        if length > crate::host::Name::MAX_WIRE_LEN {
            return Err(error::Packet::NameLength {
                actual: length,
                maximum: crate::host::Name::MAX_WIRE_LEN,
            });
        }
        Ok(())
    }

    fn read(field: Field<'_, Self>, length: u16) -> Result<Read<'_>, Self::Error> {
        let input = field.packet.bytes;
        let offset = field.position.get();
        let required = usize::from(length);
        let end = offset + required;
        let bytes = input.get(offset..end).ok_or(error::Packet::Truncated {
            offset,
            required,
            actual: input.len().saturating_sub(offset),
        })?;
        Ok(Read {
            bytes,
            end: Offset::new(end as u16),
        })
    }
}

impl Mode for Validated {
    type Error = Infallible;

    fn pointer(_: Packet<'_>, _: Offset, _: Offset) -> Result<(), Self::Error> {
        Ok(())
    }

    fn label(_: Offset, _: u8) -> Result<(), Self::Error> {
        Ok(())
    }

    fn prefix(_: usize) -> Result<(), Self::Error> {
        Ok(())
    }

    fn read(field: Field<'_, Self>, length: u16) -> Result<Read<'_>, Self::Error> {
        let start = field.position.get();
        let end = start + usize::from(length);
        Ok(Read {
            // SAFETY: the complete immutable traversal checked this exact range.
            bytes: unsafe { field.packet.bytes.get_unchecked(start..end) },
            end: Offset::new(end as u16),
        })
    }
}

impl<'id> Span<'id> {
    pub(in crate::wire) fn slice<'packet>(self, packet: Bound<'packet, 'id>) -> &'packet [u8] {
        let Span {
            start,
            length,
            packet: _proof,
        } = self;
        let field = Field {
            packet: packet.packet,
            position: start,
            mode: marker::PhantomData,
        };
        packet::validated(Validated::read(field, length)).bytes
    }
}

#[derive(Clone, Copy)]
pub(in crate::wire) struct Field<'packet, M> {
    packet: Packet<'packet>,
    position: Offset,
    mode: marker::PhantomData<M>,
}

impl<'packet> Field<'packet, Checked> {
    pub(super) const fn checked(packet: Packet<'packet>, position: Offset) -> Self {
        Self {
            packet,
            position,
            mode: marker::PhantomData,
        }
    }
}

impl<'packet, M: Mode> Field<'packet, M> {
    fn array<const N: usize>(self) -> Result<([u8; N], Offset), M::Error> {
        const { assert!(N <= u16::MAX as usize) };
        let read = M::read(self, N as u16)?;
        let Ok(bytes) = read.bytes.try_into() else {
            unreachable!("width")
        };
        Ok((bytes, read.end))
    }

    pub(super) fn decode(mut self) -> Result<Part<'packet>, M::Error> {
        let ([length], end) = self.array()?;
        if length & 0xc0 == 0xc0 {
            let ([_, low], end) = self.array()?;
            let target = Offset::new(u16::from_be_bytes([length & 0x3f, low]));
            M::pointer(self.packet, self.position, target)?;
            return Ok(Part::Pointer { target, end });
        }
        M::label(self.position, length)?;
        self.position = end;
        Ok(Part::Label(M::read(self, u16::from(length))?))
    }
}

impl<'packet, 'id, M: Mode> Cursor<'packet, 'id, M> {
    pub(in crate::wire) const fn position(self) -> Offset {
        self.field.position
    }

    pub(in crate::wire) fn name(&mut self) -> Result<Name<'id>, M::Error> {
        let offset = self.field.position;
        let mut prefix = 0usize;
        let anchor = loop {
            let position = self.field.position;
            let part = self.field.decode()?;
            self.field.position = part.end();
            let label = match part {
                Part::Pointer { target, .. } => {
                    break if position == offset {
                        target
                    } else {
                        Offset::new(u16::MAX)
                    };
                }
                Part::Label(label) => label,
            };
            if label.bytes.is_empty() {
                break offset;
            }
            prefix += label.bytes.len() + 1;
            M::prefix(prefix + 1)?;
        };
        Ok(Name {
            offset,
            anchor,
            packet: self.proof,
        })
    }

    pub(in crate::wire) fn u16(&mut self) -> Result<u16, M::Error> {
        Ok(u16::from_be_bytes(self.array()?))
    }

    pub(in crate::wire) fn u32(&mut self) -> Result<u32, M::Error> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], M::Error> {
        let (bytes, end) = self.field.array()?;
        self.field.position = end;
        Ok(bytes)
    }

    /// Normalizes ordinary TTLs while preserving OPT's extended response metadata.
    pub(in crate::wire) fn record(&mut self) -> Result<Record<'id>, M::Error> {
        let owner = self.name()?;
        let kind = records::Kind::from_wire(self.u16()?);
        let class = records::Class::from_wire(self.u16()?);
        let ttl = self.u32()?;
        let ttl = if kind != records::Kind::OPT && ttl & 0x8000_0000 != 0 {
            0
        } else {
            ttl
        };
        let length = self.u16()?;
        let start = self.field.position;
        self.bytes(length)?;
        Ok(Record {
            owner,
            kind,
            class,
            ttl,
            data: Span {
                start,
                length,
                packet: self.proof,
            },
        })
    }

    pub(in crate::wire) fn bytes(&mut self, length: u16) -> Result<&'packet [u8], M::Error> {
        let read = M::read(self.field, length)?;
        self.field.position = read.end;
        Ok(read.bytes)
    }
}

/// An error ends the current packet traversal; callers do not resume this cursor.
#[derive(Clone, Copy)]
pub(in crate::wire) struct Cursor<'packet, 'id, M = Checked> {
    pub(super) field: Field<'packet, M>,
    pub(super) proof: region::Identity<'id>,
}

pub(in crate::wire) struct Answers<'id> {
    first: Option<Record<'id>>,
    rest: ops::Range<Offset>,
}

impl<'id> Answers<'id> {
    pub(in crate::wire) fn records(
        self,
        packet: Bound<'_, 'id>,
    ) -> impl Iterator<Item = Record<'id>> {
        let mut cursor = Cursor::<Validated> {
            field: Field {
                packet: packet.packet,
                position: self.rest.start,
                mode: marker::PhantomData,
            },
            proof: packet.proof,
        };
        self.first.into_iter().chain(iter::from_fn(move || {
            (cursor.field.position != self.rest.end).then(|| packet::validated(cursor.record()))
        }))
    }
}

impl<'packet, 'id> Cursor<'packet, 'id> {
    pub(in crate::wire) fn answers<'storage>(
        &mut self,
        count: u16,
        chain: Chain<'storage, 'id>,
    ) -> Result<(Answers<'id>, Result<Chain<'storage, 'id>, NonZero<u16>>), error::Packet> {
        let mut scan = *self;
        let mut chain = Ok(chain);
        let mut answers = Answers {
            first: None,
            rest: scan.position()..scan.position(),
        };
        for _ in 0..count {
            let record = scan.record()?;
            let end = scan.position();
            if record.is_in(records::Kind::CNAME) {
                scan.field.position = record.data.start;
                let target = scan.name()?;
                if scan.position() != end {
                    return Err(error::Packet::RecordName {
                        actual: scan.position().raw(),
                        expected: end.raw(),
                    });
                }
                chain = match chain {
                    Ok(chain) => chain.push(record, target),
                    Err(actual) => Err(actual.saturating_add(1)),
                };
            } else {
                if answers.first.is_none() {
                    answers.first = Some(record);
                    answers.rest.start = end;
                }
                answers.rest.end = end;
            }
        }
        self.field.position = scan.position();
        Ok((answers, chain))
    }
}
