use std::{mem, str};

use o3::buffer::{
    bytes::bounded::Value,
    storage::{Str, inline},
};

use crate::{
    host::{
        Error,
        sealed::{self, MAX_PRESENTATION_LEN},
    },
    wire::packet::sealed::Expanded,
};

/// Validated canonical ASCII hostname stored inline.
#[repr(transparent)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Name {
    pub(super) bytes: Str<inline::Bytes<MAX_PRESENTATION_LEN>>,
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

    pub(crate) fn try_decode(expanded: Expanded<'_>) -> Result<Self, Error> {
        let (Some(total), labels) = expanded.into_parts() else {
            return Err(Error::NoLabels);
        };
        sealed::assemble(total, labels)
    }

    pub fn as_str(&self) -> &str {
        self.bytes.as_str()
    }

    pub(crate) fn labels(&self) -> impl Iterator<Item = &[u8]> {
        self.bytes.as_bytes().split(|byte| *byte == b'.')
    }
}

impl<'a> From<&'a Name> for Value<&'a [u8], MAX_PRESENTATION_LEN> {
    fn from(name: &'a Name) -> Self {
        Self::from(&name.bytes)
    }
}

const _: () = assert!(mem::size_of::<Name>() == MAX_PRESENTATION_LEN + 1);
