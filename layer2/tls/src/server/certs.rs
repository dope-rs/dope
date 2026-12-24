use crate::trust::pairs;
use dope_manifold::log;
use rustls::{server, sign};
use std::{fmt, marker, path, sync, time};

const LOOK: time::Duration = time::Duration::from_secs(1);

/// certificates by name, reloaded when the files change and logged to `L`
pub struct Certs<L> {
    pairs: Vec<Pair>,
    names: Vec<(Box<str>, usize)>,
    last: time::Instant,
    log: marker::PhantomData<fn(L)>,
}

/// the resolver of one worker; on any other thread there is no certificate
pub(super) struct Own<L>(crate::crypto::Homed<Certs<L>>);

struct Pair {
    cert: path::PathBuf,
    key: path::PathBuf,
    seen: [Option<Stamp>; 2],
    held: sync::Arc<sign::CertifiedKey>,
    is_stale: bool,
}

#[derive(Clone, Copy, PartialEq)]
struct Stamp {
    dev: u64,
    ino: u64,
    len: u64,
    sec: i64,
    nanos: i64,
}

fn stamp(file: &path::Path) -> Option<Stamp> {
    use std::{fs::metadata, os::unix::fs::MetadataExt};
    let stat = metadata(file).ok()?;
    Some(Stamp {
        dev: stat.dev(),
        ino: stat.ino(),
        len: stat.len(),
        sec: stat.ctime(),
        nanos: stat.ctime_nsec(),
    })
}

impl<L> fmt::Debug for Certs<L> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("Certs").finish_non_exhaustive()
    }
}

impl<L> From<Certs<L>> for Own<L> {
    fn from(certs: Certs<L>) -> Self {
        Self(crate::crypto::Homed::new(certs))
    }
}

impl<L> fmt::Debug for Own<L> {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        out.debug_struct("Own").finish_non_exhaustive()
    }
}

impl<L: log::Log> server::ResolvesServerCert for Own<L> {
    fn resolve(&self, hello: server::ClientHello<'_>) -> Option<sync::Arc<sign::CertifiedKey>> {
        self.0.lend()?.choose(&hello)
    }
}

impl<L: log::Log> Certs<L> {
    pub fn open(
        files: impl IntoIterator<Item = (path::PathBuf, path::PathBuf)>,
    ) -> Result<Self, crate::Invalid> {
        let provider = crate::Server::provider();
        let pairs = files
            .into_iter()
            .map(|(cert, key)| Pair::open(cert, key, &provider))
            .collect::<Result<Vec<_>, _>>()?;
        if pairs.is_empty() {
            use rustls::Error;
            return Err(Error::NoCertificatesPresented.into());
        }
        let mut certs = Self {
            pairs,
            names: Vec::new(),
            last: time::Instant::now(),
            log: marker::PhantomData,
        };
        certs.index();
        Ok(certs)
    }

    /// the certificate for a hello; looks at the files at most once a second
    pub fn choose(
        &mut self,
        hello: &server::ClientHello<'_>,
    ) -> Option<sync::Arc<sign::CertifiedKey>> {
        let now = time::Instant::now();
        if now.duration_since(self.last) >= LOOK {
            self.last = now;
            self.look();
        }
        self.pair(hello).map(|pair| pair.held.clone())
    }

    fn index(&mut self) {
        self.names.clear();
        for (at, pair) in self.pairs.iter().enumerate() {
            use webpki::EndEntityCert;
            let leaf = pair.held.cert.first();
            if let Some(cert) = leaf.and_then(|der| EndEntityCert::try_from(der).ok()) {
                let names = cert.valid_dns_names();
                self.names.extend(names.map(|name| {
                    let name = name.strip_prefix('*').unwrap_or(name);
                    (name.to_ascii_lowercase().into(), at)
                }));
            }
        }
        self.names.sort_unstable();
    }

    #[cold]
    fn look(&mut self) {
        let mut changed = false;
        for pair in &mut self.pairs {
            changed |= matches!(pair.look::<L>(), Look::Anew);
        }
        if changed {
            self.index();
        }
    }

    fn find(&self, name: &str, schemes: &[rustls::SignatureScheme]) -> Option<&Pair> {
        let first = self.names.partition_point(|(known, _at)| **known < *name);
        self.names[first..]
            .iter()
            .take_while(|(known, _at)| **known == *name)
            .map(|entry| &self.pairs[entry.1])
            .find(|pair| pair.held.key.choose_scheme(schemes).is_some())
    }

    fn pair(&self, hello: &server::ClientHello<'_>) -> Option<&Pair> {
        if let [only] = self.pairs.as_slice() {
            return Some(only);
        }
        let schemes = hello.signature_schemes();
        let name = hello.server_name().unwrap_or_default();
        let wild = name.find('.').map_or("", |dot| &name[dot..]);
        self.find(name, schemes)
            .or_else(|| self.find(wild, schemes))
            .or_else(|| {
                let mut pairs = self.pairs.iter();
                pairs.find(|pair| pair.held.key.choose_scheme(schemes).is_some())
            })
    }
}

/// result of checking a pair's files
enum Look {
    Same,
    Anew,
}

impl Pair {
    fn open(
        cert: path::PathBuf,
        key: path::PathBuf,
        provider: &rustls::crypto::CryptoProvider,
    ) -> Result<Self, crate::Invalid> {
        let seen = [&cert, &key].map(|file| stamp(file));
        let held = pairs::load(&cert, &key, provider)?.into();
        Ok(Self {
            cert,
            key,
            seen,
            held,
            is_stale: false,
        })
    }

    fn look<L: log::Log>(&mut self) -> Look {
        let seen = [&self.cert, &self.key].map(|file| stamp(file));
        let is_new = seen != self.seen;
        if !is_new && !self.is_stale {
            return Look::Same;
        }
        self.seen = seen;
        match pairs::load(&self.cert, &self.key, &crate::Server::provider()) {
            Ok(held) => {
                self.held = held.into();
                self.is_stale = false;
                L::info(format_args!("{} is read", self.cert.display()));
                Look::Anew
            }
            Err(error) => {
                if is_new {
                    L::warn(format_args!("{error} The certificate in use stays."));
                }
                self.is_stale = true;
                Look::Same
            }
        }
    }
}
