use crate::{record, record::key};
use dope_manifold::io;

const EMPTIES: u8 = 32;

/// received data: decrypted text, then the next record
pub(crate) struct Come {
    pub(crate) rx: key::Open,
    pub(crate) text: io::Joined,
    empties: u8,
    /// unread handshake or alert bytes
    pub(crate) words: Vec<u8>,
}

/// what the next record held; `true` if it was the last of the input
pub(crate) enum Next {
    Dry,
    Text(bool),
    Words(rustls::ContentType, bool),
}

impl Come {
    pub(crate) fn new(rx: key::Open) -> Self {
        Self {
            rx,
            text: io::Joined::default(),
            empties: 0,
            words: Vec::new(),
        }
    }

    pub(crate) fn next(&mut self, input: &mut io::Input<'_>) -> Result<Next, record::Breach> {
        use crate::record::{DATA, key::Opened};
        let at = self.text.end();
        let bytes = &mut input.get_mut()[at..];
        let Some(Opened { kind, text, size }) = self.rx.next(bytes)? else {
            return Ok(Next::Dry);
        };
        let is_last = size == bytes.len();
        if kind != DATA || !self.words.is_empty() {
            let kind = kind.into();
            self.word(kind, &bytes[text])?;
            self.text.pass(size);
            return Ok(Next::Words(kind, is_last));
        }
        if text.is_empty() {
            self.empty()?;
        } else {
            self.empties = 0;
        }
        self.text.join(input, text, size);
        Ok(Next::Text(is_last))
    }

    #[cold]
    fn word(&mut self, kind: rustls::ContentType, bytes: &[u8]) -> Result<(), record::Breach> {
        use rustls::{Error, InvalidMessage};
        let cause: Error = if bytes.is_empty() && kind != rustls::ContentType::ApplicationData {
            InvalidMessage::InvalidEmptyPayload.into()
        } else if !self.words.is_empty() && kind != rustls::ContentType::Handshake {
            rustls::PeerMisbehaved::MessageInterleavedWithHandshakeMessage.into()
        } else if matches!(
            kind,
            rustls::ContentType::Handshake | rustls::ContentType::Alert
        ) {
            self.words.extend_from_slice(bytes);
            return Ok(());
        } else {
            InvalidMessage::InvalidContentType.into()
        };
        Err(record::Breach::new(
            rustls::AlertDescription::UnexpectedMessage,
            cause,
        ))
    }

    /// counts consecutive records and messages without text
    #[cold]
    pub(crate) fn empty(&mut self) -> Result<(), record::Breach> {
        self.empties += 1;
        if self.empties > EMPTIES {
            return Err(record::Breach::new(
                rustls::AlertDescription::UnexpectedMessage,
                rustls::PeerMisbehaved::TooManyEmptyFragments,
            ));
        }
        Ok(())
    }
}
