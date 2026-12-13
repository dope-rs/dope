mod source;

use std::{mem, net};

use dope_sys::io::socket::msg::source::Address;

/// One initialized Darwin packet-info control message, prepared once per source.
#[derive(Clone, Copy, Debug)]
#[repr(C, align(4))]
pub struct Control([[u8; 4]; 8]);

const V4: u32 = (size_of::<libc::cmsghdr>() + size_of::<libc::in_pktinfo>()) as u32;
const V6: u32 = (size_of::<libc::cmsghdr>() + size_of::<libc::in6_pktinfo>()) as u32;

impl AsRef<[u8]> for Control {
    fn as_ref(&self) -> &[u8] {
        if u32::from_ne_bytes(self.0[0]) == V4 {
            self.0[..6].as_flattened()
        } else {
            self.0.as_flattened()
        }
    }
}

const _: () = {
    assert!(size_of::<libc::cmsghdr>() == 12);
    assert!(mem::offset_of!(libc::cmsghdr, cmsg_len) == 0);
    assert!(mem::offset_of!(libc::cmsghdr, cmsg_level) == 4);
    assert!(mem::offset_of!(libc::cmsghdr, cmsg_type) == 8);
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
        let mut words = [[0; 4]; 8];
        let source = source.get();
        let scope = match source {
            net::SocketAddr::V4(_) => 0,
            net::SocketAddr::V6(source) => source.scope_id(),
        };
        let (len, level, kind) = match source.ip().to_canonical() {
            net::IpAddr::V4(source) => {
                words[4] = source.octets();
                (V4, libc::IPPROTO_IP, libc::IP_PKTINFO)
            }
            net::IpAddr::V6(source) => {
                words[3..7]
                    .as_flattened_mut()
                    .copy_from_slice(&source.octets());
                words[7] = scope.to_ne_bytes();
                (V6, libc::IPPROTO_IPV6, libc::IPV6_PKTINFO)
            }
        };
        words[0] = len.to_ne_bytes();
        words[1] = level.to_ne_bytes();
        words[2] = kind.to_ne_bytes();
        Self(words)
    }
}
