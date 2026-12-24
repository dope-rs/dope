use crate::{app, codec, packet};
use dope::timer;
use dope_tls::{aws_lc_rs::error, crypto};

const LIFE: timer::Span = timer::Span::ms(15_000);

/// address validation tokens (RFC 9000, 8.1.2)
pub(crate) struct Tokens(crypto::Key);

impl Tokens {
    pub(crate) fn new(secret: &[u8; 32]) -> Result<Self, error::Unspecified> {
        use dope_tls::crypto::Sha256;
        Ok(Self(Sha256::hmac().try_key(secret)?))
    }

    fn mac(&self, bytes: &[u8], path: &impl app::Path) -> [u8; packet::TAG] {
        use dope_tls::crypto::Slot;
        let address = path.address();
        let mut slot = Slot::EMPTY;
        let mut mac = self.0.start(&mut slot);
        mac.update(bytes);
        mac.update(address.as_addr().as_bytes());
        mac.update(path.head());
        *mac.prefix()
    }

    pub(crate) fn write(
        &self,
        path: &impl app::Path,
        first: &packet::Cid,
        now: timer::Tick,
        out: &mut codec::Writer<'_>,
    ) -> Result<(), codec::Code> {
        let mut bytes = [0; 5 + packet::Cid::MOST];
        let body = &mut bytes[..5 + first.as_ref().len()];
        if out.room() < body.len() + packet::TAG {
            return Err(codec::Code::Internal);
        }
        let Ok(time) = u32::try_from(now.ns() / 1_000_000_000) else {
            return Err(codec::Code::Internal);
        };
        body[..4].copy_from_slice(&time.to_be_bytes());
        body[4] = first.len;
        body[5..].copy_from_slice(first.as_ref());
        out.put(body).or(Err(codec::Code::Internal))?;
        out.put(&self.mac(body, path))
            .or(Err(codec::Code::Internal))
    }

    pub(crate) fn read(
        &self,
        path: &impl app::Path,
        token: &[u8],
        now: timer::Tick,
    ) -> Option<packet::Cid> {
        use dope_tls::aws_lc_rs::constant_time::verify_slices_are_equal;
        let (body, tag) = token.split_last_chunk::<{ packet::TAG }>()?;
        let (time, rest) = body.split_first_chunk()?;
        let (&len, id) = rest.split_first()?;
        let age = (now.ns() / 1_000_000_000).checked_sub(u64::from(u32::from_be_bytes(*time)))?;
        if id.len() != usize::from(len) || age > LIFE.get() / 1000 {
            return None;
        }
        let first = packet::Cid::new(id)?;
        verify_slices_are_equal(&self.mac(body, path), tag).ok()?;
        Some(first)
    }
}
