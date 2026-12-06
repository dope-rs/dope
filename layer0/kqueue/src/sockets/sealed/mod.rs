mod source;

use std::{mem, net, ptr, slice};

use dope_sys::io::socket::msg::source::Address;

/// One initialized Darwin packet-info control message, prepared once per source.
#[derive(Clone, Copy, Debug)]
#[repr(C)]
pub struct Control {
    len: libc::socklen_t,
    level: libc::c_int,
    kind: libc::c_int,
    packet: [u8; size_of::<libc::in6_pktinfo>()],
}

impl AsRef<[u8]> for Control {
    fn as_ref(&self) -> &[u8] {
        // SAFETY: the fields have no padding and len covers the header and initialized payload.
        unsafe { slice::from_raw_parts(ptr::from_ref(self).cast(), self.len as usize) }
    }
}

const _: () = {
    assert!(size_of::<libc::cmsghdr>() == 12);
    assert!(mem::offset_of!(Control, len) == mem::offset_of!(libc::cmsghdr, cmsg_len));
    assert!(mem::offset_of!(Control, level) == mem::offset_of!(libc::cmsghdr, cmsg_level));
    assert!(mem::offset_of!(Control, kind) == mem::offset_of!(libc::cmsghdr, cmsg_type));
    assert!(mem::offset_of!(Control, packet) == 12);
    assert!(align_of::<libc::cmsghdr>() == align_of::<Control>());
    assert!(size_of::<Control>() == 32);
    assert!(size_of::<libc::in_pktinfo>() == 12);
    assert!(mem::offset_of!(libc::in_pktinfo, ipi_spec_dst) == 4);
    assert!(size_of::<libc::in6_pktinfo>() == 20);
    assert!(mem::offset_of!(libc::in6_pktinfo, ipi6_addr) == 0);
    assert!(mem::offset_of!(libc::in6_pktinfo, ipi6_ifindex) == 16);
};

impl From<Address> for Control {
    fn from(source: Address) -> Control {
        let mut packet = [0; size_of::<libc::in6_pktinfo>()];
        let source = source.get();
        let scope = match source {
            net::SocketAddr::V4(_) => 0,
            net::SocketAddr::V6(source) => source.scope_id(),
        };
        let (level, kind, len) = match source.ip().to_canonical() {
            net::IpAddr::V4(source) => {
                packet[4..8].copy_from_slice(&source.octets());
                (
                    libc::IPPROTO_IP,
                    libc::IP_PKTINFO,
                    size_of::<libc::in_pktinfo>(),
                )
            }
            net::IpAddr::V6(source) => {
                packet[..16].copy_from_slice(&source.octets());
                packet[16..].copy_from_slice(&scope.to_ne_bytes());
                (
                    libc::IPPROTO_IPV6,
                    libc::IPV6_PKTINFO,
                    size_of::<libc::in6_pktinfo>(),
                )
            }
        };
        Self {
            len: (size_of::<libc::cmsghdr>() + len) as libc::socklen_t,
            level,
            kind,
            packet,
        }
    }
}
