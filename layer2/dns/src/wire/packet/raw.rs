use std::{convert::Infallible, iter, marker, num::NonZero, ops};

use crate::wire::response::aliases::Chain;
use o3::base::cell::region;

use crate::wire::packet::{
    self, Bound, Labels, Name, Offset, Packet, Part, Read, Record, error, records,
};

#[derive(Clone, Copy)]
pub(in crate::wire) struct Span<'id> {
    pub(super) start: Offset,
    pub(super) end: Offset,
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
    ///
    /// # Safety
    /// Validated mode requires the exact range's immutable traversal proof.
    unsafe fn read(
        packet: Packet<'_>,
        position: Offset,
        length: u16,
    ) -> Result<Read<'_>, Self::Error>;

    /// # Safety
    /// Validated mode requires the exact range's immutable traversal proof.
    unsafe fn array<const N: usize>(
        packet: Packet<'_>,
        position: Offset,
    ) -> Result<([u8; N], Offset), Self::Error> {
        const { assert!(N <= u16::MAX as usize) };
        // SAFETY: checked mode admits N bytes; validated mode retains that range.
        let read = unsafe { Self::read(packet, position, N as u16)? };
        // SAFETY: both modes return exactly N initialized bytes in this packet.
        Ok((unsafe { *read.bytes.as_ptr().cast::<[u8; N]>() }, read.end))
    }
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

    unsafe fn read(
        packet: Packet<'_>,
        position: Offset,
        length: u16,
    ) -> Result<Read<'_>, Self::Error> {
        packet::bytes(packet, position, length)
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

    unsafe fn read(
        packet: Packet<'_>,
        position: Offset,
        length: u16,
    ) -> Result<Read<'_>, Self::Error> {
        let start = position.get();
        let end = start + usize::from(length);
        Ok(Read {
            // SAFETY: the complete immutable traversal checked this exact range.
            bytes: unsafe { packet.bytes.get_unchecked(start..end) },
            end: Offset::new(end as u16),
        })
    }
}

impl<'id> Span<'id> {
    pub(in crate::wire) fn slice<'packet>(self, packet: Bound<'packet, 'id>) -> &'packet [u8] {
        let Span {
            start,
            end,
            packet: _proof,
        } = self;
        // SAFETY: record admission checked this range in the same branded,
        // immutable packet; the retained Span preserves its ordered endpoints.
        packet::validated(unsafe {
            Validated::read(packet.packet, start, end.raw().wrapping_sub(start.raw()))
        })
        .bytes
    }
}

pub(super) struct Label<'packet> {
    pub(super) packet: Packet<'packet>,
    pub(super) position: Offset,
}

impl<'packet> Label<'packet> {
    pub(super) fn try_read(self) -> Result<Part<'packet>, error::Packet> {
        // SAFETY: checked mode validates every accessed range and tag.
        unsafe { self.decode::<Checked>() }
    }

    /// Validated mode requires a position reached by the immutable traversal.
    unsafe fn decode<M: Mode>(&self) -> Result<Part<'packet>, M::Error> {
        let Self { packet, position } = *self;
        // SAFETY: checked mode validates; otherwise the traversal proves this header.
        let ([length], end) = unsafe { M::array::<1>(packet, position)? };
        if length & 0xc0 == 0xc0 {
            // SAFETY: the same traversal proves both compression-pointer bytes.
            let ([_, low], end) = unsafe { M::array::<2>(packet, position)? };
            let target = Offset::new(u16::from_be_bytes([length & 0x3f, low]));
            M::pointer(packet, position, target)?;
            return Ok(Part::Pointer { target, end });
        }
        M::label(position, length)?;
        // SAFETY: validation establishes this label's entire immutable range.
        Ok(Part::Label(unsafe {
            M::read(packet, end, u16::from(length))?
        }))
    }
}

/// Checked compressed name retained in its original immutable packet.
pub(crate) struct Expanded<'packet> {
    next: Label<'packet>,
    remaining: usize,
}

impl<'packet> Expanded<'packet> {
    pub(super) fn try_new(mut labels: Labels<'packet>) -> Result<Self, error::Packet> {
        let next = Label {
            packet: labels.packet,
            position: labels.position,
        };
        while labels.next().transpose()?.is_some() {}
        Ok(Self {
            next,
            remaining: labels.expanded_len,
        })
    }

    pub(crate) fn into_parts(self) -> (Option<usize>, impl Iterator<Item = &'packet [u8]>) {
        (self.remaining.checked_sub(1), self)
    }
}

impl<'packet> Iterator for Expanded<'packet> {
    type Item = &'packet [u8];

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }
        loop {
            // SAFETY: the complete immutable traversal was admitted before
            // publication. Positive remaining length excludes the terminator.
            match packet::validated(unsafe { self.next.decode::<Validated>() }) {
                Part::Pointer { target, .. } => self.next.position = target,
                Part::Label(label) => {
                    self.next.position = label.end;
                    self.remaining -= label.bytes.len() + 1;
                    return Some(label.bytes);
                }
            }
        }
    }
}

impl<'packet, 'id, M: Mode> Cursor<'packet, 'id, M> {
    pub(in crate::wire) const fn position(self) -> Offset {
        self.position
    }

    pub(in crate::wire) fn name(&mut self) -> Result<Name<'id>, M::Error> {
        let offset = self.position;
        let mut prefix = 0usize;
        let anchor = loop {
            let position = self.position;
            // SAFETY: unchecked cursors retain the exact immutable record traversal.
            let part = unsafe {
                Label {
                    packet: self.packet.packet,
                    position,
                }
                .decode::<M>()?
            };
            self.position = part.end();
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
            packet: self.packet.proof,
        })
    }

    pub(in crate::wire) fn u16(&mut self) -> Result<u16, M::Error> {
        Ok(u16::from_be_bytes(self.array()?))
    }

    pub(in crate::wire) fn u32(&mut self) -> Result<u32, M::Error> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], M::Error> {
        // SAFETY: unchecked cursors retain the exact immutable record traversal.
        let (bytes, end) = unsafe { M::array::<N>(self.packet.packet, self.position)? };
        self.position = end;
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
        let start = self.position;
        self.bytes(length)?;
        let end = self.position;
        Ok(Record {
            owner,
            kind,
            class,
            ttl,
            data: Span {
                start,
                end,
                packet: self.packet.proof,
            },
        })
    }

    pub(in crate::wire) fn bytes(&mut self, length: u16) -> Result<&'packet [u8], M::Error> {
        // SAFETY: unchecked cursors retain the exact immutable record traversal.
        let read = unsafe { M::read(self.packet.packet, self.position, length)? };
        self.position = read.end;
        Ok(read.bytes)
    }
}

/// An error ends the current packet traversal; callers do not resume this cursor.
#[derive(Clone, Copy)]
pub(in crate::wire) struct Cursor<'packet, 'id, M = Checked> {
    pub(super) packet: Bound<'packet, 'id>,
    pub(super) position: Offset,
    pub(super) mode: marker::PhantomData<M>,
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
            packet,
            position: self.rest.start,
            mode: marker::PhantomData,
        };
        self.first.into_iter().chain(iter::from_fn(move || {
            (cursor.position != self.rest.end).then(|| packet::validated(cursor.record()))
        }))
    }
}

impl<'packet, 'id> Cursor<'packet, 'id> {
    pub(in crate::wire) fn answers<'storage>(
        &mut self,
        count: u16,
        chain: Chain<'storage, 'id>,
    ) -> Result<(Answers<'id>, Result<Chain<'storage, 'id>, NonZero<u16>>), error::Packet> {
        let mut chain = Ok(chain);
        let mut answers = Answers {
            first: None,
            rest: self.position..self.position,
        };
        for _ in 0..count {
            let record = self.record()?;
            if record.is_in(records::Kind::CNAME) {
                let target = record.name(self.packet)?;
                chain = match chain {
                    Ok(chain) => chain.push(record, target),
                    Err(actual) => Err(actual.saturating_add(1)),
                };
            } else {
                if answers.first.is_none() {
                    answers.first = Some(record);
                    answers.rest.start = self.position;
                }
                answers.rest.end = self.position;
            }
        }
        Ok((answers, chain))
    }
}
