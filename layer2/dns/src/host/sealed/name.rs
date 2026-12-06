use std::{mem, str};

use o3::buffer::{bytes, storage::inline};

use crate::{
    host::{
        Error,
        sealed::{self, MAX_PRESENTATION_LEN},
    },
    wire::packet,
};

/// Validated canonical ASCII hostname stored inline.
#[repr(transparent)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Name {
    pub(super) bytes: inline::Bytes<MAX_PRESENTATION_LEN>,
}

impl Name {
    pub(crate) const MAX_WIRE_LEN: usize = MAX_PRESENTATION_LEN + 2;

    pub(crate) fn wire_len(&self) -> usize {
        self.bytes.len() + 2
    }

    pub fn parse(input: &str) -> Result<Self, Error> {
        let input = match input.strip_suffix('.') {
            Some(trimmed) => trimmed,
            None => input,
        };
        sealed::assemble(input.len(), input.split('.').map(str::as_bytes))
    }

    pub(crate) fn try_decode(expanded: packet::raw::Expanded<'_>) -> Result<Self, Error> {
        let (Some(total), labels) = expanded.into_parts() else {
            return Err(Error::NoLabels);
        };
        sealed::assemble(total, labels)
    }

    pub fn as_str(&self) -> &str {
        // SAFETY: assemble stores only ASCII labels and dots; this borrow retains them.
        unsafe { str::from_utf8_unchecked(self.bytes.as_ref()) }
    }

    pub(crate) fn labels(&self) -> impl Iterator<Item = &[u8]> {
        self.bytes.as_ref().split(|byte| *byte == b'.')
    }
}

impl<'a> From<&'a Name> for bytes::Prefix<'a, MAX_PRESENTATION_LEN> {
    fn from(name: &'a Name) -> Self {
        Self::from(&name.bytes)
    }
}

const _: () = assert!(mem::size_of::<Name>() == MAX_PRESENTATION_LEN + 1);
