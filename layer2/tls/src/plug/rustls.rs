use dope_manifold::{
    desk,
    io::layer::{self, peer},
    log,
};
use rustls::{client, server};
use std::{marker, path};

/// TLS by rustls, with the records of `R`: its own, or those of another crate
///
/// ```
/// use dope_manifold::{
///     desk,
///     io::layer::{self, peer},
/// };
/// use dope_tls::{Client, Trust, Wire, rustls};
/// use std::sync::Arc;
///
/// /// settings of one's own: the keys go to `SSLKEYLOGFILE`, so that Wireshark reads along
/// struct Told;
///
/// impl layer::Client for Told {
///     type Side = Client;
///     type Wire<'d, U, P>
///         = Wire<'d, Client, P>
///     where
///         U: desk::Pool<Fault: From<layer::Fault>>,
///         P: desk::Carry<'d, U> + layer::Secure<'d, Client>;
///
///     fn side(to: &peer::Peer<'_>) -> Result<Option<Client>, layer::Refused> {
///         use rustls::{KeyLogFile, pki_types::ServerName};
///         let mut config = Client::config(Trust::try_from(&to.trust)?, to.alpn, to.identity)?;
///         config.key_log = Arc::new(KeyLogFile::new());
///         let name = ServerName::try_from(to.name).map_err(layer::Refused::new)?;
///         let mut client = Client::new(config, name);
///         client.ask = to.ask;
///         Ok(Some(client))
///     }
/// }
/// ```
pub struct Rustls<R = crate::Library>(marker::PhantomData<R>);

/// the old one too only for who has records of it
const fn versions(is_old: bool) -> crate::Versions {
    use rustls::{SupportedProtocolVersion, version::TLS13};
    static NEW: [&SupportedProtocolVersion; 1] = [&TLS13];
    if is_old {
        use rustls::ALL_VERSIONS;
        ALL_VERSIONS
    } else {
        &NEW
    }
}

impl<R> layer::Server for Rustls<R>
where
    R: layer::Maker<
            server::UnbufferedServerConnection,
            Records: layer::Records<Error = rustls::Error>,
        >,
{
    type Keys<L: log::Log> = crate::Certs<L>;
    type Door = crate::Door;
    type Line<'d> = crate::Line<'d>;
    type Side<'d> = crate::Server<'d, R>;
    type Wire<'d, P: layer::Secure<'d, Self::Side<'d>>> = crate::Wire<'d, Self::Side<'d>, P>;

    const HELLO: u32 = 8 << 10;
    const REST: u32 = 4 << 10;

    fn read<L: log::Log>(
        cert: &path::Path,
        key: &path::Path,
    ) -> Result<crate::Certs<L>, layer::Refused> {
        Ok(crate::Certs::open([(cert.into(), key.into())])?)
    }

    fn door<L: log::Log>(keys: crate::Certs<L>) -> Result<crate::Door, layer::Refused> {
        Ok(crate::Door::open(versions(R::OLD), keys, &[], None)?)
    }

    fn side<'d>(door: &crate::Door, alpn: &[&[u8]], line: &'d crate::Line<'d>) -> Self::Side<'d> {
        crate::Server::new(door.offer(alpn), line)
    }
}

impl<R> layer::Client for Rustls<R>
where
    R: layer::Maker<
            client::UnbufferedClientConnection,
            Records: layer::Records<Error = rustls::Error>,
        >,
{
    type Side = crate::Client<R>;
    type Wire<'d, U, P>
        = crate::Wire<'d, crate::Client<R>, P>
    where
        U: desk::Pool<Fault: From<layer::Fault>>,
        P: desk::Carry<'d, U> + layer::Secure<'d, crate::Client<R>>;

    fn side(to: &peer::Peer<'_>) -> Result<Option<crate::Client<R>>, layer::Refused> {
        use crate::Trust;
        use rustls::pki_types::ServerName;
        const NAME: &str = "the host is no name that a certificate can have";
        let trust = Trust::try_from(&to.trust)?;
        let config = crate::Client::open(versions(R::OLD), trust, to.alpn, to.identity)?;
        let name = ServerName::try_from(to.name).map_err(|_bad| layer::Refused::new(NAME))?;
        let mut client = crate::Client::new(config, name);
        client.ask = to.ask;
        Ok(Some(client))
    }
}
