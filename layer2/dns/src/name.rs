use crate::invalid;
use o3::{data::bytes::scan, store::vector};
use std::fmt;

pub(crate) const WIRE: usize = 255;
pub(crate) const RUNS: usize = WIRE - 1;
pub(crate) const MOST: usize = RUNS - 1;
pub(crate) const LABEL: u8 = 63;

pub(crate) enum Label {
    End,
    Run(u8),
    Pointer(u8),
}

impl Label {
    pub(crate) const fn read(first: u8) -> Option<Self> {
        const POINTER: u8 = !LABEL;
        match first {
            0 => Some(Self::End),
            1..=LABEL => Some(Self::Run(first)),
            POINTER.. => Some(Self::Pointer(first & LABEL)),
            _ => None,
        }
    }
}

/// a valid host name (RFC 1035, 2.3.4)
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Name {
    text: vector::Borne<scan::Class<{ scan::ALL }, true>, u8, MOST, vector::Copied>,
}

impl fmt::Debug for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.as_str().fmt(f)
    }
}

impl Name {
    pub fn parse(input: &str) -> Result<Self, invalid::Name> {
        let input = input.strip_suffix('.').unwrap_or(input);
        let mut at = 0;
        for label in input.split('.') {
            let length = label.len();
            if !(1..=usize::from(LABEL)).contains(&length) {
                return Err(invalid::Name::Label { at, length });
            }
            if label.starts_with('-') {
                return Err(invalid::Name::Hyphen(at));
            }
            if label.ends_with('-') {
                return Err(invalid::Name::Hyphen(at + length - 1));
            }
            at += length + 1;
        }
        let mut text = vector::Borne::blank();
        for (at, byte) in input.bytes().enumerate() {
            use o3::data::bytes::scan::HOST;
            let Ok(class) = scan::Class::<HOST, true>::parse(byte) else {
                return Err(invalid::Name::Byte { at, byte });
            };
            let Ok(place) = text.vacant() else {
                return Err(invalid::Name::Length(input.len()));
            };
            place.insert(class.lower());
        }
        Ok(Self { text })
    }

    pub fn as_str(&self) -> &str {
        use o3::data::bytes::scan::Ascii;
        Ascii::from(self.text.as_ref()).as_str()
    }
}

const _: () = assert!(size_of::<Name>() == MOST + 1);
