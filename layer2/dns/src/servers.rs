use crate::invalid;
use dope_sys::socket::addr;
use o3::store::vector;
use std::net;

const PORT: u16 = 53;
pub(crate) const MOST: u8 = 4;

/// name servers, asked in order
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Servers {
    list: vector::Borne<addr::Internet, u8, { MOST as usize }, vector::Copied>,
}

impl Servers {
    pub fn new(list: impl IntoIterator<Item = net::SocketAddr>) -> Result<Self, invalid::Servers> {
        let mut servers = Self {
            list: vector::Borne::blank(),
        };
        for server in list {
            if server.port() == 0 {
                return Err(invalid::Servers::Port(server));
            }
            let address = addr::Internet::from(&server);
            if servers.as_ref().contains(&address) {
                return Err(invalid::Servers::Repeat(server));
            }
            let Ok(place) = servers.list.vacant() else {
                return Err(invalid::Servers::More(server));
            };
            place.insert(address);
        }
        if servers.as_ref().is_empty() {
            return Err(invalid::Servers::Empty);
        }
        Ok(servers)
    }

    /// parses `/etc/resolv.conf`: the first four, or 127.0.0.1 if there are none
    pub fn parse(text: &str) -> Result<Self, invalid::Servers> {
        let mut servers = Self {
            list: vector::Borne::blank(),
        };
        for (line, text) in (1..).zip(text.lines()) {
            use std::net::IpAddr;
            let mut words = text.split_ascii_whitespace();
            if words.next() != Some("nameserver") {
                continue;
            }
            let ip = words.next().unwrap_or_default().parse::<IpAddr>();
            let ip = ip.map_err(|cause| invalid::Servers::Address { line, cause })?;
            let server = addr::Internet::from(&net::SocketAddr::new(ip, PORT));
            if !servers.as_ref().contains(&server)
                && let Ok(place) = servers.list.vacant()
            {
                place.insert(server);
            }
        }
        if servers.as_ref().is_empty()
            && let Ok(place) = servers.list.vacant()
        {
            use std::net::Ipv4Addr;
            let local = net::SocketAddr::from((Ipv4Addr::LOCALHOST, PORT));
            place.insert(addr::Internet::from(&local));
        }
        Ok(servers)
    }
}

impl AsRef<[addr::Internet]> for Servers {
    fn as_ref(&self) -> &[addr::Internet] {
        self.list.as_ref()
    }
}
