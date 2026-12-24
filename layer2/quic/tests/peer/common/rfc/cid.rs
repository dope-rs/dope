use std::fmt;

/// a connection ID
#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub(crate) struct Cid {
    bytes: [u8; 20],
    len: u8,
}

impl Cid {
    pub(crate) fn new(bytes: &[u8]) -> Self {
        let mut id = Self::default();
        id.bytes[..bytes.len()].copy_from_slice(bytes);
        id.len = bytes.len() as u8;
        id
    }

    /// an ID in the format of dope-quic: worker number, then a random word
    pub(crate) fn of(worker: u32, random: u64) -> Self {
        Self::new(&[&worker.to_be_bytes()[..], &random.to_be_bytes()].concat())
    }
}

impl From<u64> for Cid {
    fn from(id: u64) -> Self {
        Self::new(&id.to_be_bytes())
    }
}

impl AsRef<[u8]> for Cid {
    fn as_ref(&self) -> &[u8] {
        &self.bytes[..self.len.into()]
    }
}

impl fmt::Debug for Cid {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(out, "{:02x?}", self.as_ref())
    }
}
