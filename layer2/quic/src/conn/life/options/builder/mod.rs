mod invalid;

pub use invalid::Invalid;

use crate::{conn::{life, machine::storage::capacity}, proto::param, security::secrets};
use capacity::Role as _;
use life::options;

/// Unchecked construction state promoted only by [`Builder::try_build`].
#[must_use = "connection-option builders must be promoted with try_build"]
pub struct Builder {
    pub(super) path: options::Path,
    pub(super) dgrams: options::Dgram,
    pub(super) streams: options::Streams,
    pub(super) journals: options::Journals,
    pub(super) security: options::Security,
}

impl Builder {
    pub fn params(mut self, value: param::Set) -> Self {
        self.path.params = value;
        self
    }

    pub fn max_pmtu(mut self, value: u64) -> Self {
        self.path.max_pmtu = value;
        self
    }

    pub fn pending(mut self, value: usize) -> Self {
        self.dgrams.pending = value;
        self
    }

    pub fn incoming(mut self, value: usize) -> Self {
        self.dgrams.incoming = value;
        self
    }

    pub fn events(mut self, value: usize) -> Self {
        self.streams.events = value;
        self
    }

    pub fn recv_parts(mut self, value: usize) -> Self {
        self.streams.receive_segments = value;
        self
    }

    pub fn send_bytes(mut self, value: usize) -> Self {
        self.streams.max_send_bytes = value;
        self
    }

    pub fn resident(mut self, value: usize) -> Self {
        self.streams.max_send_resident = value;
        self
    }

    pub fn send_parts(mut self, value: usize) -> Self {
        self.streams.send_segments = value;
        self
    }

    pub fn local_bidi(mut self, value: usize) -> Self {
        self.streams.local_bidi = value;
        self
    }

    pub fn local_uni(mut self, value: usize) -> Self {
        self.streams.local_uni = value;
        self
    }

    pub fn packet<const N: usize>(mut self) -> Self {
        self.journals.packet = capacity::Capacity::constant::<N>();
        self
    }

    pub fn crypto<const N: usize>(mut self) -> Self {
        self.journals.crypto = capacity::Capacity::constant::<N>();
        self
    }

    pub fn control<const N: usize>(mut self) -> Self {
        self.journals.control = capacity::Capacity::constant::<N>();
        self
    }

    pub fn stream<const N: usize>(mut self) -> Self {
        self.journals.stream = capacity::Capacity::constant::<N>();
        self
    }

    pub fn try_packet(mut self, actual: usize) -> Result<Self, Invalid> {
        let Some(value) = capacity::Capacity::try_new(actual) else {
            return Err(Invalid::PacketJournal {
                actual,
                minimum: capacity::Packet::MIN.get() as usize,
                maximum: u16::MAX as usize,
            });
        };
        self.journals.packet = value;
        Ok(self)
    }

    pub fn try_crypto(mut self, actual: usize) -> Result<Self, Invalid> {
        let Some(value) = capacity::Capacity::try_new(actual) else {
            return Err(Invalid::CryptoJournal {
                actual,
                minimum: capacity::Crypto::MIN.get() as usize,
                maximum: u16::MAX as usize,
            });
        };
        self.journals.crypto = value;
        Ok(self)
    }

    pub fn try_control(mut self, actual: usize) -> Result<Self, Invalid> {
        let Some(value) = capacity::Capacity::try_new(actual) else {
            return Err(Invalid::ControlJournal {
                actual,
                minimum: capacity::Control::MIN.get() as usize,
                maximum: u16::MAX as usize,
            });
        };
        self.journals.control = value;
        Ok(self)
    }

    pub fn try_stream(mut self, actual: usize) -> Result<Self, Invalid> {
        let Some(value) = capacity::Capacity::try_new(actual) else {
            return Err(Invalid::StreamJournal {
                actual,
                minimum: capacity::Stream::MIN.get() as usize,
                maximum: u16::MAX as usize,
            });
        };
        self.journals.stream = value;
        Ok(self)
    }

    /// Configures the secret used to derive tokens for locally issued CIDs.
    ///
    /// `None` disables additional local CID issuance as well as stateless-reset
    /// generation. The initial CID remains usable. A nonempty local CID and a
    /// secret allow the runtime to supply additional CIDs within the peer's
    /// negotiated limit.
    ///
    /// Each endpoint must supply unused CIDs for its peer to respond on new
    /// paths. Without an unused peer CID, path validation waits for a
    /// NEW_CONNECTION_ID; it does not reuse another path's CID. Configure both
    /// endpoints when address changes are required. A secret alone does not
    /// guarantee migration: address policy, validation and route capacity still
    /// apply.
    pub fn reset(mut self, value: Option<[u8; 32]>) -> Self {
        self.security.stateless_reset_secret = value.map(secrets::Reset);
        self
    }

    pub fn retry(mut self, secret: [u8; 32]) -> Self {
        self.security.require_address_validation = true;
        self.security.retry_token_secret = Some(secrets::Retry(secret));
        self
    }

    pub fn validation(mut self, secret: [u8; 32]) -> Self {
        self.security.retry_token_secret = Some(secrets::Retry(secret));
        self
    }

    pub fn try_build(self) -> Result<options::Options, Invalid> {
        let Self {
            path,
            dgrams,
            streams,
            journals,
            security,
        } = self;
        let (path, peer) = path.try_prove()?;
        let dgrams = dgrams.try_prove()?;
        let streams = streams.try_prove(peer)?;
        Ok(options::Options {
            transport: path,
            datagrams: dgrams,
            streams,
            journals: journals.promote(),
            security,
        })
    }
}
