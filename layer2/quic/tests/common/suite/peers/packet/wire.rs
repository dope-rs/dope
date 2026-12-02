use crate::common::peer::sealer::Raw;
use crate::common::suite::peers::packet::Error;
use dope_quic::{
    security::{
        crypto::{Key, op},
        qkdf::origin,
    },
    wire::packet::kind,
};
use rustls::quic::{Connection, KeyChange, Secrets};

#[derive(Default)]
pub(super) struct Wire {
    pub output: [Vec<u8>; 3],
    pub read: Option<Key<kind::Handshake, origin::Peer, op::Open>>,
    pub write: Option<Raw>,
    pub early: Option<Raw>,
    pub application: Option<(Key<kind::OneRtt, origin::Peer, op::Open>, Raw)>,
    pub next: Option<Secrets>,
    epoch: usize,
}

impl Wire {
    pub(super) fn write(&mut self, tls: &mut Connection, next: u64) -> Result<(), Error> {
        loop {
            match tls.write_hs(&mut self.output[self.epoch]) {
                Some(KeyChange::Handshake { keys }) => {
                    self.read = Some(Key::try_new(keys.remote).map_err(Error::Crypto)?);
                    self.write = Some(Raw::from_keys(keys.local, 0).map_err(Error::Key)?);
                    self.epoch = 1;
                }
                Some(KeyChange::OneRtt {
                    keys,
                    next: secrets,
                }) => {
                    self.early = None;
                    self.application = Some((
                        Key::try_new(keys.remote).map_err(Error::Crypto)?,
                        Raw::from_keys(keys.local, next).map_err(Error::Key)?,
                    ));
                    self.next = Some(secrets);
                    self.epoch = 2;
                }
                None => return Ok(()),
            }
        }
    }
}
