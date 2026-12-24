use crate::kernel;
use std::num;

const WIDTH: usize = size_of::<u16>();
const HEAD: usize = round(size_of::<libc::cmsghdr>());
const SPACE: usize = HEAD + round(WIDTH);

/// the rounding of `CMSG_LEN` and `CMSG_SPACE`
const fn round(size: usize) -> usize {
    size.next_multiple_of(align_of::<libc::cmsghdr>())
}

/// the UDP_SEGMENT control message, which splits one send into packets
#[repr(C, align(8))]
pub struct Segment([u8; SPACE]);

impl Segment {
    pub const BLANK: Self = Self([0; SPACE]);

    pub fn new(size: num::NonZeroU16) -> Self {
        use libc::{IPPROTO_UDP, c_int};
        use std::mem::offset_of;
        const UDP_SEGMENT: c_int = 103;
        let record = libc::cmsghdr {
            cmsg_len: (HEAD + WIDTH) as _,
            cmsg_level: IPPROTO_UDP,
            cmsg_type: UDP_SEGMENT,
        };
        let len = record.cmsg_len.to_ne_bytes();
        let mut bytes = [0; SPACE];
        bytes[offset_of!(libc::cmsghdr, cmsg_len)..][..len.len()].copy_from_slice(&len);
        for (at, value) in [
            (offset_of!(libc::cmsghdr, cmsg_level), record.cmsg_level),
            (offset_of!(libc::cmsghdr, cmsg_type), record.cmsg_type),
        ] {
            bytes[at..][..4].copy_from_slice(&value.to_ne_bytes());
        }
        bytes[HEAD..][..WIDTH].copy_from_slice(&size.get().to_ne_bytes());
        Self(bytes)
    }

    /// the segment size, if the bytes are exactly one such message
    pub fn parse(bytes: &[u8]) -> Result<num::NonZeroU16, kernel::Error> {
        let size = match bytes.get(HEAD..HEAD + WIDTH) {
            Some(&[low, high]) => num::NonZeroU16::new(u16::from_ne_bytes([low, high])),
            _ => None,
        };
        match size {
            Some(size) if Self::new(size).0 == *bytes => Ok(size),
            _ => Err(kernel::Error::EINVAL),
        }
    }
}

const _: () = assert!(align_of::<Segment>() >= align_of::<libc::cmsghdr>());
