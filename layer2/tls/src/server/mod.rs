use dope_manifold::{io::layer, log};
use rustls::{crypto, server};
use std::{marker, rc, sync};

pub(crate) mod certs;
pub(crate) mod door;
pub(crate) mod line;

/// TLS settings for incoming connections, and the queue for their handshakes; `R` makes the records
pub struct Server<'d, R = crate::Library> {
    pub(crate) door: rc::Rc<crate::Door>,
    pub(crate) line: &'d crate::Line<'d>,
    maker: marker::PhantomData<fn() -> R>,
}

impl<R> Clone for Server<'_, R> {
    fn clone(&self) -> Self {
        Self {
            door: self.door.clone(),
            ..*self
        }
    }
}

impl<'d, R: layer::Maker<server::UnbufferedServerConnection>> Server<'d, R> {
    pub fn new(door: impl Into<crate::Door>, line: &'d crate::Line<'d>) -> Self {
        let mut door = door.into();
        if R::SECRETS {
            door.tells();
        }
        Self {
            door: rc::Rc::new(door),
            line,
            maker: marker::PhantomData,
        }
    }
}

impl Server<'_> {
    pub fn provider() -> crypto::CryptoProvider {
        use crate::crypto::packet::provide;
        use rustls::{NamedGroup, crypto::aws_lc_rs::default_provider};
        let mut provider = default_provider();
        // AES-128 before AES-256, in each group of three
        for group in provider.cipher_suites.as_chunks_mut::<3>().0 {
            group.swap(0, 1);
        }
        provider
            .kx_groups
            .retain(|group| group.name() != NamedGroup::secp384r1);
        provide(&mut provider);
        provider
    }

    /// why TLS has ended a connection, for logs
    pub fn fault(cause: &rustls::Error) -> layer::Fault {
        use crate::wire::fault::words;
        words(cause).into()
    }

    /// with a `ca`, clients must present a certificate issued by it
    pub fn config<L: log::Log>(
        certs: crate::Certs<L>,
        alpn: &[&[u8]],
        ca: Option<sync::Arc<rustls::RootCertStore>>,
    ) -> Result<crate::Door, crate::Invalid> {
        use rustls::ALL_VERSIONS;
        crate::Door::open(ALL_VERSIONS, certs, alpn, ca)
    }
}
