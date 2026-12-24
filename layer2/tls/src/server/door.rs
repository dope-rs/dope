use std::{marker, rc, sync};

/// server configs of one worker: the preferred groups, then all for a client that shares none of them
///
/// ```compile_fail,E0277
/// fn start(door: dope_tls::Door) {
///     std::thread::spawn(move || drop(door));
/// }
/// ```
///
/// ```
/// fn start(certs: dope_tls::Certs<()>) {
///     std::thread::spawn(move || {
///         let door = dope_tls::Server::config(certs, &[b"h2"], None);
///         drop(door);
///     });
/// }
/// ```
pub struct Door {
    pub(crate) first: sync::Arc<rustls::ServerConfig>,
    last: Option<sync::Arc<rustls::ServerConfig>>,
    home: marker::PhantomData<rc::Rc<()>>,
}

fn offer(config: &rustls::ServerConfig, alpn: &[&[u8]]) -> sync::Arc<rustls::ServerConfig> {
    use crate::side::offers;
    let mut config = config.clone();
    config.alpn_protocols = offers(alpn);
    config.into()
}

impl Door {
    pub(crate) fn new(first: rustls::ServerConfig, last: rustls::ServerConfig) -> Self {
        let last = Some(Self::from(last).first);
        Self {
            last,
            ..first.into()
        }
    }

    /// the same certificates for other protocols
    pub fn offer(&self, alpn: &[&[u8]]) -> Self {
        Self {
            first: offer(&self.first, alpn),
            last: self.last.as_ref().map(|last| offer(last, alpn)),
            home: marker::PhantomData,
        }
    }

    /// lets rustls hand out the secrets of its connections
    pub(crate) fn tells(&mut self) {
        for config in [&mut self.first].into_iter().chain(&mut self.last) {
            sync::Arc::make_mut(config).enable_secret_extraction = true;
        }
    }

    /// the config to retry a failed hello with, if there is one
    pub fn again(&self, cause: &rustls::Error) -> Option<&sync::Arc<rustls::ServerConfig>> {
        use rustls::PeerIncompatible;
        match cause {
            rustls::Error::PeerIncompatible(PeerIncompatible::NoKxGroupsInCommon) => {
                self.last.as_ref()
            }
            _ => None,
        }
    }
}

/// the config tried first
impl AsRef<sync::Arc<rustls::ServerConfig>> for Door {
    fn as_ref(&self) -> &sync::Arc<rustls::ServerConfig> {
        &self.first
    }
}

/// a single config, without tickets or session resumption
impl From<rustls::ServerConfig> for Door {
    fn from(mut config: rustls::ServerConfig) -> Self {
        use rustls::server::NoServerSessionStorage;
        config.session_storage = sync::Arc::new(NoServerSessionStorage {});
        config.send_tls13_tickets = 0;
        config.max_early_data_size = 0;
        config.send_half_rtt_data = false;
        Self {
            first: config.into(),
            last: None,
            home: marker::PhantomData,
        }
    }
}
