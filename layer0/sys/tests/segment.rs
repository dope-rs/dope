#[test]
fn record() {
    use dope_sys::socket::msg::Segment;
    let size = const {
        use std::num::NonZeroU16;
        NonZeroU16::new(1200).expect("segment size")
    };
    let mut segment = Segment::new(size);
    // SAFETY: the walk that the system's own macros make over one live record
    unsafe {
        use libc::{CMSG_DATA, CMSG_FIRSTHDR, CMSG_LEN, CMSG_NXTHDR, CMSG_SPACE, msghdr};
        use std::{mem::zeroed, slice::from_raw_parts};
        let bytes = from_raw_parts((&raw const segment).cast::<u8>(), size_of::<Segment>());
        assert_eq!(Segment::parse(bytes), Ok(size));
        assert!(Segment::parse(&bytes[1..]).is_err() && Segment::parse(&[0; 16]).is_err());
        let mut head: msghdr = zeroed();
        head.msg_control = (&raw mut segment).cast();
        head.msg_controllen = size_of::<Segment>() as _;
        let first = CMSG_FIRSTHDR(&head);
        assert_eq!(((*first).cmsg_level, (*first).cmsg_type), (17, 103));
        assert_eq!((*first).cmsg_len as u32, CMSG_LEN(2));
        assert_eq!(size_of::<Segment>(), CMSG_SPACE(2) as usize);
        let value = CMSG_DATA(first).cast::<u16>().read_unaligned();
        assert_eq!(value, 1200);
        assert!(CMSG_NXTHDR(&head, first).is_null());
    }
}
