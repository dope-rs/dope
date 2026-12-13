use std::{mem, net};

use o3::base::num::bounded;

use crate::io::socket::{
    Domain,
    addr::{Addr, CAPACITY, Error, FAMILY_BYTES, Socklen, Source, field, split},
};

const V4: usize = mem::size_of::<libc::sockaddr_in>();
const V6: usize = mem::size_of::<libc::sockaddr_in6>();

/// Compact IPv4 or IPv6 storage retaining its selected native length.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct Internet {
    _align: [libc::sockaddr_in6; 0],
    bytes: [u8; V6],
    len: bounded::raw::NonZeroU32<1, { V6 as u32 }>,
}

impl Internet {
    /// Decodes one native address without copying its borrowed storage.
    pub fn try_parse(bytes: &[u8]) -> Result<net::SocketAddr, Error> {
        if bytes.len() > CAPACITY {
            return Err(Error::Storage {
                actual: bytes.len(),
                capacity: CAPACITY,
            });
        }
        Self::decode(split(bytes)?)
    }

    pub(super) fn decode((family, body): (i32, &[u8])) -> Result<net::SocketAddr, Error> {
        match family {
            libc::AF_INET => {
                let v = address::<{ V4 - FAMILY_BYTES }>(family, body)?;
                Ok(net::SocketAddrV4::new(
                    net::Ipv4Addr::from_octets(field::<2, _, _>(v)),
                    u16::from_be_bytes(field::<0, _, _>(v)),
                )
                .into())
            }
            libc::AF_INET6 => {
                let v = address::<{ V6 - FAMILY_BYTES }>(family, body)?;
                Ok(net::SocketAddrV6::new(
                    net::Ipv6Addr::from_octets(field::<6, _, _>(v)),
                    u16::from_be_bytes(field::<0, _, _>(v)),
                    u32::from_ne_bytes(field::<2, _, _>(v)),
                    u32::from_ne_bytes(field::<22, _, _>(v)),
                )
                .into())
            }
            _ => Err(Error::Unsupported {
                family,
                actual: FAMILY_BYTES + body.len(),
            }),
        }
    }

    pub fn from_std<S: Source>(address: &net::SocketAddr) -> Self {
        let mut bytes = [0; V6];
        let (domain, len) = match address {
            net::SocketAddr::V4(v) => {
                bytes[2..4].copy_from_slice(&v.port().to_be_bytes());
                bytes[4..8].copy_from_slice(&v.ip().octets());
                (Domain::Inet4, bounded::raw::NonZeroU32::fixed::<V4>())
            }
            net::SocketAddr::V6(v) => {
                bytes[2..4].copy_from_slice(&v.port().to_be_bytes());
                bytes[4..8].copy_from_slice(&v.flowinfo().to_ne_bytes());
                bytes[8..24].copy_from_slice(&v.ip().octets());
                bytes[24..28].copy_from_slice(&v.scope_id().to_ne_bytes());
                (Domain::Inet6, bounded::raw::NonZeroU32::fixed::<V6>())
            }
        };
        bytes[..FAMILY_BYTES].copy_from_slice(&S::header(
            domain,
            Socklen(len.extend::<0, { CAPACITY as u32 }>()),
        ));
        Self {
            _align: [],
            bytes,
            len,
        }
    }

    pub fn as_addr(&self) -> Addr<'_> {
        Addr::new(&self.bytes, self.len)
    }

    pub fn domain(&self) -> Domain {
        if self.len.into_usize() == V4 {
            Domain::Inet4
        } else {
            Domain::Inet6
        }
    }
}

fn address<const N: usize>(family: i32, body: &[u8]) -> Result<&[u8; N], Error> {
    body.first_chunk().ok_or(Error::Address {
        family,
        actual: FAMILY_BYTES + body.len(),
        required: FAMILY_BYTES + N,
    })
}

const _: () = {
    let family = mem::offset_of!(libc::sockaddr_storage, ss_family);
    assert!(mem::offset_of!(libc::sockaddr_in, sin_family) == family);
    assert!(mem::offset_of!(libc::sockaddr_in6, sin6_family) == family);
    assert!(mem::offset_of!(libc::sockaddr_in, sin_port) == 2);
    assert!(mem::offset_of!(libc::sockaddr_in, sin_addr) == 4);
    assert!(mem::offset_of!(libc::sockaddr_in6, sin6_port) == 2);
    assert!(mem::offset_of!(libc::sockaddr_in6, sin6_flowinfo) == 4);
    assert!(mem::offset_of!(libc::sockaddr_in6, sin6_addr) == 8);
    assert!(mem::offset_of!(libc::sockaddr_in6, sin6_scope_id) == 24);
    assert!(mem::size_of::<Internet>() <= 32);
};
