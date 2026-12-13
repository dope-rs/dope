use std::marker;

use crate::lookup::error;
use crate::wire::packet::sealed::{Field, Validated};
use crate::wire::packet::{self, Labels, Part};

/// Checked compressed name retained in its original immutable packet.
pub(crate) struct Expanded<'packet> {
    next: Field<'packet, Validated>,
    remaining: usize,
}

impl<'packet> Expanded<'packet> {
    pub(in crate::wire::packet) fn try_new(
        mut labels: Labels<'packet>,
    ) -> Result<Self, error::Packet> {
        let position = labels.position;
        while labels.next().transpose()?.is_some() {}
        Ok(Self {
            next: Field {
                packet: labels.packet,
                position,
                mode: marker::PhantomData,
            },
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
            match packet::validated(self.next.decode()) {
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
