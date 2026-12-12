use std::{convert::Infallible, marker, mem};

use o3::base::cell::region;

use crate::{
    host,
    lookup::error,
    wire::{Offset, records},
};

const MAX_POINTER_HOPS: usize = 32;

pub(crate) mod raw;

fn validated<T>(result: Result<T, Infallible>) -> T {
    match result {
        Ok(value) => value,
        Err(never) => match never {},
    }
}

#[derive(Clone, Copy)]
pub(in crate::wire) struct Packet<'packet> {
    bytes: &'packet [u8],
}

#[derive(Clone, Copy)]
pub(in crate::wire) struct Bound<'packet, 'id> {
    packet: Packet<'packet>,
    proof: region::Identity<'id>,
}

#[derive(Clone, Copy)]
pub(in crate::wire) struct Name<'id> {
    offset: Offset,
    /// Inline start, sole pointer target, or `u16::MAX` for a prefixed pointer.
    anchor: Offset,
    packet: region::Identity<'id>,
}

impl Name<'_> {
    fn is_at_inline(self, other: Self) -> bool {
        self.anchor == other.offset && other.anchor == other.offset
    }
}

#[derive(Clone, Copy)]
pub(in crate::wire) struct Record<'id> {
    owner: Name<'id>,
    kind: records::Kind,
    class: records::Class,
    ttl: u32,
    pub(in crate::wire) data: raw::Span<'id>,
}

/// Callers discard this traversal on its first error.
struct Labels<'packet> {
    packet: Packet<'packet>,
    position: Offset,
    pointer_hops: usize,
    expanded_len: usize,
}

pub(in crate::wire) struct Read<'packet> {
    bytes: &'packet [u8],
    end: Offset,
}

enum Part<'packet> {
    Label(Read<'packet>),
    Pointer { target: Offset, end: Offset },
}

impl Part<'_> {
    const fn end(&self) -> Offset {
        match self {
            Self::Label(read) => read.end,
            Self::Pointer { end, .. } => *end,
        }
    }
}

impl<'packet> Packet<'packet> {
    pub(in crate::wire) fn try_new(bytes: &'packet [u8]) -> Result<Self, error::Packet> {
        if bytes.len() > usize::from(u16::MAX) {
            return Err(error::Packet::Length {
                actual: bytes.len(),
                maximum: usize::from(u16::MAX),
            });
        }
        Ok(Self { bytes })
    }

    pub(in crate::wire) fn scope<R>(self, f: impl for<'id> FnOnce(Bound<'packet, 'id>) -> R) -> R {
        region::Seed::scope(&mut (), |seed, ()| {
            f(Bound {
                packet: self,
                proof: seed.token().proof(),
            })
        })
    }
}

impl<'packet, 'id> Bound<'packet, 'id> {
    pub(in crate::wire) const fn bytes(self) -> &'packet [u8] {
        self.packet.bytes
    }

    pub(in crate::wire) const fn cursor(self, position: Offset) -> raw::Cursor<'packet, 'id> {
        raw::Cursor {
            packet: self,
            position,
            mode: marker::PhantomData,
        }
    }

    pub(in crate::wire) fn eq_host(
        self,
        name: Name<'id>,
        question: Name<'id>,
        expected: &crate::host::Name,
    ) -> Result<bool, error::Packet> {
        if name.is_at_inline(question) {
            return Ok(true);
        }
        self.labels(name).matches(expected.labels().map(Ok))
    }

    pub(in crate::wire) fn compare_host(
        self,
        name: Name<'id>,
        expected: &crate::host::Name,
    ) -> Result<Option<host::Mismatch>, error::Packet> {
        let mut actual = self.labels(name);
        let mut expected = expected.labels();
        let mut index = 0;
        loop {
            match (actual.next().transpose()?, expected.next()) {
                (Some(actual), Some(expected)) => {
                    if actual.len() != expected.len() {
                        return Ok(Some(host::Mismatch::LabelLength {
                            index,
                            actual: actual.len(),
                            expected: expected.len(),
                        }));
                    }
                    for (offset, (actual, expected)) in actual.iter().zip(expected).enumerate() {
                        if !actual.eq_ignore_ascii_case(expected) {
                            return Ok(Some(host::Mismatch::LabelByte {
                                index,
                                offset,
                                actual: *actual,
                                expected: *expected,
                            }));
                        }
                    }
                }
                (None, None) => return Ok(None),
                (Some(actual), None) => {
                    return Ok(Some(host::Mismatch::ExtraLabel {
                        index,
                        actual: actual.len(),
                    }));
                }
                (None, Some(expected)) => {
                    return Ok(Some(host::Mismatch::MissingLabel {
                        index,
                        expected: expected.len(),
                    }));
                }
            }
            index += 1;
        }
    }

    pub(in crate::wire) fn eq_name(
        self,
        actual: Name<'id>,
        expected: Name<'id>,
    ) -> Result<bool, error::Packet> {
        if actual.is_at_inline(expected) || expected.is_at_inline(actual) {
            return Ok(true);
        }
        self.labels(actual).matches(self.labels(expected))
    }

    pub(in crate::wire) fn compare_root(
        self,
        name: Name<'id>,
    ) -> Result<Option<host::Mismatch>, error::Packet> {
        Ok(self
            .labels(name)
            .next()
            .transpose()?
            .map(|actual| host::Mismatch::ExtraLabel {
                index: 0,
                actual: actual.len(),
            }))
    }

    pub(in crate::wire) fn expand(
        self,
        name: Name<'id>,
    ) -> Result<raw::Expanded<'packet>, error::Packet> {
        raw::Expanded::try_new(self.labels(name))
    }

    fn labels(self, name: Name<'id>) -> Labels<'packet> {
        let Name {
            offset,
            packet: _proof,
            ..
        } = name;
        Labels {
            packet: self.packet,
            position: offset,
            pointer_hops: 0,
            expanded_len: 0,
        }
    }
}

impl<'id> Record<'id> {
    pub(in crate::wire) const fn owner(self) -> Name<'id> {
        self.owner
    }

    pub(in crate::wire) const fn kind(self) -> records::Kind {
        self.kind
    }

    pub(in crate::wire) fn is_in(self, kind: records::Kind) -> bool {
        self.kind == kind && self.class == records::Class::IN
    }

    pub(in crate::wire) const fn ttl(self) -> u32 {
        self.ttl
    }

    pub(in crate::wire) fn name<'packet>(
        self,
        packet: Bound<'packet, 'id>,
    ) -> Result<Name<'id>, error::Packet> {
        let mut cursor = packet.cursor(self.data.start);
        let name = cursor.name()?;
        if cursor.position() != self.data.end {
            return Err(error::Packet::RecordName {
                actual: cursor.position().raw(),
                expected: self.data.end.raw(),
            });
        }
        Ok(name)
    }
}

impl Labels<'_> {
    fn matches<'a>(
        mut self,
        mut expected: impl Iterator<Item = Result<&'a [u8], error::Packet>>,
    ) -> Result<bool, error::Packet> {
        loop {
            match (self.next().transpose()?, expected.next().transpose()?) {
                (Some(actual), Some(want)) if actual.eq_ignore_ascii_case(want) => {}
                (None, None) => return Ok(true),
                _ => return Ok(false),
            }
        }
    }
}

impl<'packet> Iterator for Labels<'packet> {
    type Item = Result<&'packet [u8], error::Packet>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let part = match (raw::Label {
                packet: self.packet,
                position: self.position,
            })
            .try_read()
            {
                Ok(part) => part,
                Err(error) => return Some(Err(error)),
            };
            let label = match part {
                Part::Pointer { target, .. } => {
                    self.pointer_hops += 1;
                    if self.pointer_hops > MAX_POINTER_HOPS {
                        return Some(Err(error::Packet::PointerHops {
                            actual: self.pointer_hops,
                            maximum: MAX_POINTER_HOPS,
                        }));
                    }
                    self.position = target;
                    continue;
                }
                Part::Label(label) => label,
            };
            if label.bytes.is_empty() {
                return None;
            }
            self.position = label.end;
            let total = self.expanded_len + label.bytes.len() + 1;
            if total + 1 > crate::host::Name::MAX_WIRE_LEN {
                return Some(Err(error::Packet::NameLength {
                    actual: total + 1,
                    maximum: crate::host::Name::MAX_WIRE_LEN,
                }));
            }
            self.expanded_len = total;
            return Some(Ok(label.bytes));
        }
    }
}

fn bytes<'packet>(
    packet: Packet<'packet>,
    offset: Offset,
    required: u16,
) -> Result<Read<'packet>, error::Packet> {
    let input = packet.bytes;
    let offset = offset.get();
    let required = usize::from(required);
    let actual = input.len().saturating_sub(offset);
    let end = offset + required;
    let value = input.get(offset..end).ok_or(error::Packet::Truncated {
        offset,
        required,
        actual,
    })?;
    Ok(Read {
        bytes: value,
        end: Offset::new(end as u16),
    })
}

const _: () = {
    assert!(mem::size_of::<Name<'static>>() == 2 * mem::size_of::<u16>());
    assert!(mem::size_of::<Record<'static>>() == 16);
    assert!(mem::size_of::<raw::Cursor<'static, 'static>>() == 3 * mem::size_of::<usize>());
    assert!(
        mem::size_of::<raw::Cursor<'static, 'static, raw::Validated>>()
            == mem::size_of::<raw::Cursor<'static, 'static>>()
    );
    assert!(!mem::needs_drop::<Packet<'static>>());
    assert!(!mem::needs_drop::<raw::Cursor<'static, 'static>>());
};
