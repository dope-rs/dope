use dope_sys::{
    Errno,
    io::reactor::complete::Decode,
    ring::cqe::{
        flags::Flags,
        outcome::{Outcome, Returned},
    },
};

#[test]
fn completion_flags() {
    for buffer in 0..=u16::MAX {
        for bits in 0..8 {
            let flags = Flags::new((u32::from(buffer) << 16) | bits);
            let decoded = flags.decode();
            assert_eq!(decoded.is_ok(), bits & 1 != 0 || buffer == 0);
            assert_eq!(decoded.map_or_else(Flags::from, Flags::from), flags);
        }
    }
    for bit in 3..16 {
        for known in (0..8).chain([0xffff_0007]) {
            let flags = Flags::new(known | (1 << bit));
            let invalid = flags.decode().err().expect("unknown flag");
            assert_eq!(Flags::from(invalid), flags);
        }
    }
}

#[test]
fn completion_results() {
    for (raw, canceled, aborted) in [
        (i32::MIN, false, false),
        (-i32::MAX, false, false),
        (-libc::ENOENT, true, false),
        (-libc::EALREADY, true, false),
        (-libc::ECANCELED, true, true),
        (-libc::ENOTCONN, false, true),
        (-libc::ENOTSOCK, false, false),
        (-libc::EIO, false, false),
        (-1, false, false),
        (0, false, false),
        (1, false, false),
        (i32::MAX, false, false),
    ] {
        let value = Outcome::new(raw);
        let rejected = Returned::from(value);
        assert_eq!(value.canceled(), canceled.then_some(()).ok_or(rejected));
        assert_eq!(value.aborted(), aborted.then_some(()).ok_or(rejected));
        assert_eq!(value.is_error(), (-i32::MAX..0).contains(&raw));
        match value.decode() {
            Decode::Invalid(_) => {
                assert_eq!(raw, i32::MIN);
                assert_eq!(value.bytes(), Err(rejected));
                assert_eq!(value.unit(), Err(rejected));
            }
            Decode::Error(errno) => {
                assert_eq!(-errno.code().get(), raw);
                if raw == -libc::ECANCELED {
                    assert_eq!(errno, Errno::CANCELED);
                }
                assert_eq!(value.bytes(), Ok(Err(errno)));
                assert_eq!(value.unit(), Ok(Err(errno)));
            }
            Decode::Value(bytes) => {
                assert_eq!(i32::try_from(bytes.get()), Ok(raw));
                assert_eq!(value.bytes(), Ok(Ok(bytes)));
                assert_eq!(
                    value.unit(),
                    if raw == 0 { Ok(Ok(())) } else { Err(rejected) }
                );
            }
        }
    }
}
