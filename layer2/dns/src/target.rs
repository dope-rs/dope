use crate::invalid;
use dope_sys::socket::addr;
use std::{fmt, net, num};

/// a name or an address, and a port
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Target {
    Name(Box<crate::Name>, num::NonZero<u16>),
    Peer(addr::Internet),
}

impl Target {
    /// `name:port`, `1.2.3.4:port` or `[::1]:port`; a missing port is `usual`
    pub fn parse(text: &str, usual: Option<num::NonZero<u16>>) -> Result<Self, invalid::Target> {
        let (host, port) = match text.rsplit_once(':') {
            Some((host, port)) if !text.ends_with(']') => {
                use o3::proof::decimal::{Entire, Liberal, Parsing, Signless};
                let port = Parsing::<u16, Signless, Liberal, Entire>::parse(port).ok();
                let port = port.and_then(num::NonZero::new);
                (host, port.ok_or(invalid::Target::Port)?)
            }
            _ => (text, usual.ok_or(invalid::Target::Missing)?),
        };
        if let Ok(peer) = text.parse::<net::SocketAddr>() {
            return Ok(Self::Peer((&peer).into()));
        }
        use std::net::{Ipv4Addr, Ipv6Addr};
        let inner = host
            .strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'));
        let ip = match inner {
            Some(inner) => inner.parse::<Ipv6Addr>().map(net::IpAddr::from),
            None => host.parse::<Ipv4Addr>().map(net::IpAddr::from),
        };
        if let Ok(ip) = ip {
            return Ok(Self::peer(ip, port));
        }
        let name = crate::Name::parse(host).map_err(invalid::Target::Name)?;
        Ok(Self::Name(name.into(), port))
    }

    pub fn new(host: &str, port: num::NonZero<u16>) -> Result<Self, invalid::Name> {
        match host.parse() {
            Ok(ip) => Ok(Self::peer(ip, port)),
            Err(_name) => Ok(Self::Name(crate::Name::parse(host)?.into(), port)),
        }
    }

    fn peer(ip: net::IpAddr, port: num::NonZero<u16>) -> Self {
        Self::Peer((&net::SocketAddr::new(ip, port.get())).into())
    }

    /// the name or address without the port
    pub fn host(&self) -> String {
        match self {
            Self::Name(name, _) => name.as_str().to_owned(),
            Self::Peer(peer) => peer.into_std().ip().to_string(),
        }
    }
}

impl std::str::FromStr for Target {
    type Err = invalid::Target;

    /// `name:port` or `address:port`
    fn from_str(text: &str) -> Result<Self, invalid::Target> {
        Self::parse(text, None)
    }
}

impl fmt::Display for Target {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Name(name, port) => write!(f, "{}:{port}", name.as_str()),
            Self::Peer(peer) => peer.into_std().fmt(f),
        }
    }
}
