use aws_lc_rs::{aead, error};
use rustls::{
    crypto::{aws_lc_rs::cipher_suite, cipher},
    quic,
};
use std::sync;

const TAG: usize = aead::MAX_TAG_LEN;

/// AES-GCM for QUIC packets, with reused contexts
struct Aes<const N: usize>(&'static aead::Algorithm);

/// a packet key; the sealing or opening context is built on first use
struct Packet<const N: usize> {
    suite: &'static aead::Algorithm,
    secret: zeroize::Zeroizing<[u8; N]>,
    iv: crate::crypto::Iv,
    seals: crate::crypto::Homed<Option<crate::crypto::Gcm>>,
    opens: sync::OnceLock<aead::LessSafeKey>,
}

struct Mask(crate::crypto::Block);

type Suite = Option<rustls::Tls13CipherSuite>;

static SMALL: Suite = own(
    &cipher_suite::TLS13_AES_128_GCM_SHA256,
    &Aes::<16>(&aead::AES_128_GCM),
);
static LARGE: Suite = own(
    &cipher_suite::TLS13_AES_256_GCM_SHA384,
    &Aes::<32>(&aead::AES_256_GCM),
);

/// a TLS 1.3 suite with our QUIC packet keys
const fn own<const N: usize>(
    suite: &rustls::SupportedCipherSuite,
    packets: &'static Aes<N>,
) -> Suite {
    use rustls::crypto::CipherSuiteCommon;
    let rustls::SupportedCipherSuite::Tls13(suite) = suite else {
        return None;
    };
    Some(rustls::Tls13CipherSuite {
        common: CipherSuiteCommon { ..suite.common },
        hkdf_provider: suite.hkdf_provider,
        aead_alg: suite.aead_alg,
        quic: Some(packets),
    })
}

/// replaces the packet keys of the AES suites
pub(crate) fn provide(provider: &mut rustls::crypto::CryptoProvider) {
    // the first random bytes of a process take some 30 ms: here, and not under its first peer
    if provider.secure_random.fill(&mut [0]).is_err() {
        wrong("random bytes")
    }
    for suite in &mut provider.cipher_suites {
        use rustls::CipherSuite;
        let own = match suite.suite() {
            CipherSuite::TLS13_AES_128_GCM_SHA256 => &SMALL,
            CipherSuite::TLS13_AES_256_GCM_SHA384 => &LARGE,
            _ => continue,
        };
        if let Some(own) = own {
            *suite = own.into();
        }
    }
}

#[cold]
fn wrong(what: &str) -> ! {
    use dope_sys::kernel::raw::Native;
    Native::invalid(format_args!("{what}"))
}

fn secret<const N: usize>(key: &cipher::AeadKey) -> zeroize::Zeroizing<[u8; N]> {
    match key.as_ref().try_into() {
        Ok(secret) => zeroize::Zeroizing::new(secret),
        Err(_) => wrong("QUIC key"),
    }
}

impl<const N: usize> quic::Algorithm for Aes<N> {
    fn packet_key(&self, key: cipher::AeadKey, iv: cipher::Iv) -> Box<dyn quic::PacketKey> {
        Box::new(Packet::<N> {
            suite: self.0,
            secret: secret(&key),
            iv: (&iv).into(),
            seals: crate::crypto::Homed::new(None),
            opens: sync::OnceLock::new(),
        })
    }

    fn header_protection_key(&self, key: cipher::AeadKey) -> Box<dyn quic::HeaderProtectionKey> {
        match crate::crypto::Block::new::<N>(&secret(&key)) {
            Ok(block) => Box::new(Mask(block)),
            Err(_) => wrong("QUIC key"),
        }
    }

    fn aead_key_len(&self) -> usize {
        N
    }
}

impl<const N: usize> Packet<N> {
    fn seal(
        &self,
        (number, head): (u64, &[u8]),
        text: &mut [u8],
        tag: &mut [u8; TAG],
    ) -> Result<(), error::Unspecified> {
        let mut place = self.seals.lend().ok_or(error::Unspecified)?;
        let gcm = match &mut *place {
            Some(gcm) => gcm,
            none => none.insert(crate::crypto::Gcm::new::<N>(&self.secret)?),
        };
        let mut run = gcm.start(&self.iv.at(number), head)?;
        run.here(text)?;
        run.end(tag)
    }

    fn opens(&self) -> &aead::LessSafeKey {
        self.opens.get_or_init(|| {
            use aws_lc_rs::aead::UnboundKey;
            match UnboundKey::new(self.suite, &*self.secret) {
                Ok(key) => aead::LessSafeKey::new(key),
                Err(_) => wrong("QUIC key"),
            }
        })
    }
}

impl<const N: usize> quic::PacketKey for Packet<N> {
    fn encrypt_in_place(
        &self,
        number: u64,
        head: &[u8],
        text: &mut [u8],
    ) -> Result<quic::Tag, rustls::Error> {
        let mut tag = [0; TAG];
        self.seal((number, head), text, &mut tag)
            .map_err(|_cause| rustls::Error::EncryptError)?;
        Ok(tag[..].into())
    }

    fn decrypt_in_place<'a>(
        &self,
        number: u64,
        head: &[u8],
        packet: &'a mut [u8],
    ) -> Result<&'a [u8], rustls::Error> {
        let Some((text, tag)) = packet.split_last_chunk_mut::<TAG>() else {
            return Err(rustls::Error::DecryptError);
        };
        use aws_lc_rs::aead::Nonce;
        let nonce = Nonce::assume_unique_for_key(self.iv.at(number));
        self.opens()
            .open_in_place_separate_tag(nonce, aead::Aad::from(head), tag, text)
            .map_err(|_cause| rustls::Error::DecryptError)?;
        Ok(text)
    }

    fn tag_len(&self) -> usize {
        TAG
    }

    fn confidentiality_limit(&self) -> u64 {
        1 << 23
    }

    fn integrity_limit(&self) -> u64 {
        1 << 52
    }
}

impl Mask {
    fn lay(
        &self,
        sample: &[u8],
        (first, number): (&mut u8, &mut [u8]),
        is_dark: bool,
    ) -> Result<(), rustls::Error> {
        let sample = sample.try_into();
        let sample = sample.map_err(|_size| rustls::Error::DecryptError)?;
        let [bits, mask @ ..] = self.0.mask(sample);
        let is_long = *first & 0x80 != 0;
        let bits = bits & if is_long { 0x0f } else { 0x1f };
        let plain = *first ^ if is_dark { bits } else { 0 };
        let size = usize::from(plain & 3) + 1;
        *first ^= bits;
        for (byte, mask) in number.iter_mut().zip(mask).take(size) {
            *byte ^= mask;
        }
        Ok(())
    }
}

impl quic::HeaderProtectionKey for Mask {
    fn encrypt_in_place(
        &self,
        sample: &[u8],
        first: &mut u8,
        number: &mut [u8],
    ) -> Result<(), rustls::Error> {
        self.lay(sample, (first, number), false)
    }

    fn decrypt_in_place(
        &self,
        sample: &[u8],
        first: &mut u8,
        number: &mut [u8],
    ) -> Result<(), rustls::Error> {
        self.lay(sample, (first, number), true)
    }

    fn sample_len(&self) -> usize {
        TAG
    }
}
