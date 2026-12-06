pub mod common;

use std::{mem, num};

use dope_sys::{
    Errno,
    io::reactor::complete::{
        self, Flags as _, Outcome as _,
        message::{Cut, Error, Output as _, Region},
    },
    probe::{
        self,
        receive::{Corrupt, Failure, Receive as _},
    },
    ring::Source,
};
use dope_uring::Backend;
use o3::base::num::bounded;

use crate::common::{
    cleanup::Host,
    packets::{Rejected, Word as _},
};

type Entry = <Backend as Source>::Entry<()>;
type Flags = <Entry as complete::Entry>::Flags;
const PREFIX: usize = 16;
type Output<'a, const NAME: usize, const CONTROL: usize> =
    <Backend as Source>::Message<'a, NAME, CONTROL>;
type Payload = <Backend as probe::Source>::Payload;

#[test]
fn control_word() {
    use dope_sys::table::token::{self, Codec as _, Context as _, frame::Decode as _};
    use dope_uring::Backend;
    use token::{Decoded, frame};

    type Token = <Backend as token::Source>::Token<Host>;
    type Frame = <Token as token::Codec>::Frame;

    for raw in [0, 1, 255, 1 << 56, 248 << 56, 250 << 56, 254 << 56] {
        assert_eq!(Frame::from_raw(raw).map(frame::Decode::control), Err(raw));
    }
    let key = num::NonZero::<u64>::MIN;
    assert!(matches!(Token::flight(key).decode(), Decoded::Flight(found) if found == key));
    assert!(
        matches!(Token::cancel_key(key).decode(), Decoded::CancelFlight(found) if found == key)
    );
    assert!(
        matches!(Token::shutdown().decode(), Decoded::Framework(control)
        if control.control() == Host::SHUTDOWN
            && matches!(control.decode(), frame::Control::Shutdown))
    );
    assert!(
        matches!(Token::prepare().decode(), Decoded::Framework(control)
        if matches!(control.decode(), frame::Control::ClosePrep))
    );
}

#[test]
fn retains_buffers_and_flow() {
    for buffer in 0..=u16::MAX {
        for bits in 0..8 {
            let flags = Flags::new((u32::from(buffer) << 16) | bits);
            match flags.decode() {
                Ok(meta) => {
                    assert!(bits & 1 != 0 || buffer == 0);
                    assert!(Flags::from(meta) == flags);
                }
                Err(invalid) => {
                    assert!(bits & 1 == 0 && buffer != 0);
                    assert!(Flags::from(invalid) == flags);
                }
            }
        }
    }
}

#[test]
fn retains_unknown_bits() {
    for bit in 3..16 {
        for known in [0, 1, 2, 3, 4, 5, 6, 7, 0xffff_0007] {
            let flags = Flags::new(known | (1 << bit));
            let invalid = flags.decode().err().expect("unknown flag");
            assert!(Flags::from(invalid) == flags);
        }
    }
}

#[test]
fn rejects_control_cut() {
    let mut storage = [0; PREFIX + 4 + 4 + 8];
    storage
        .first_chunk_mut::<PREFIX>()
        .expect("message prefix")
        .copy_from_slice([0, 5, 0, 0].map(u32::to_ne_bytes).as_flattened());
    assert!(matches!(
        Output::<4, 4>::parse(&storage),
        Err(Error::MissingTruncation {
            region: Region::Control,
            reported,
            available,
        }) if bounded::U64::<0, { u64::MAX }>::from(reported)
            == bounded::U64::clamp(5)
            && bounded::U64::<0, { u64::MAX }>::from(available)
                == bounded::U64::clamp(4)
    ));
}

#[test]
fn binds_payload_cut() {
    let mut storage = [0; PREFIX + 4 + 4 + 3];
    storage
        .first_chunk_mut::<PREFIX>()
        .expect("message prefix")
        .copy_from_slice(
            [0, 0, 9, libc::MSG_TRUNC as u32]
                .map(u32::to_ne_bytes)
                .as_flattened(),
        );
    let parsed = Output::<4, 4>::parse(&storage);

    let output = parsed.expect("flag proves payload truncation");
    assert_eq!(output.payload().len(), 3);
    assert!(output.payload_cut() == Cut::Truncated);
}

#[test]
fn verifies_probe_payload() {
    use dope_sys::io::socket::addr;

    assert_eq!(Payload::bytes(b"a", b"a"), Ok(()));
    assert_eq!(Payload::bytes(b"a", b"b"), Err(Corrupt));

    let mut storage = [0; PREFIX + addr::CAPACITY + 1];
    let name = mem::size_of::<libc::sockaddr_in>() as u32;
    storage[..PREFIX].copy_from_slice([name, 0, 1, 0].map(u32::to_ne_bytes).as_flattened());
    storage[PREFIX..PREFIX + addr::FAMILY_BYTES]
        .copy_from_slice(&(libc::AF_INET as libc::sa_family_t).to_ne_bytes());
    let ip = PREFIX + mem::offset_of!(libc::sockaddr_in, sin_addr);
    storage[ip] = 127;
    storage[PREFIX + addr::CAPACITY] = b'a';
    assert!(Payload::message(&storage, b"a").is_ok());
    assert!(matches!(
        Payload::message(&storage, b"b"),
        Err(Failure::Payload(Corrupt))
    ));
    storage[ip] = 192;
    assert!(matches!(
        Payload::message(&storage, b"a"),
        Err(Failure::Payload(Corrupt))
    ));
    storage[..mem::size_of::<u32>()].fill(0);
    assert!(matches!(
        Payload::message(&storage, b"a"),
        Err(Failure::Address(addr::Error::Header {
            actual: 0,
            required: addr::FAMILY_BYTES,
        }))
    ));

    storage[..PREFIX].copy_from_slice(
        [0, 0, 2, libc::MSG_TRUNC as u32]
            .map(u32::to_ne_bytes)
            .as_flattened(),
    );
    assert!(matches!(
        Payload::message(&storage, b"a"),
        Err(Failure::Truncated)
    ));
    assert!(matches!(
        Payload::message(&storage[..PREFIX], b"a"),
        Err(Failure::Frame(Error::Short { .. }))
    ));
}

#[test]
fn rejects_cancel_overflow() {
    use dope_sys::table::token::{Codec as _, Decoded};

    let token = ((249_u64 << 56) | (1_u64 << 24)).native();
    assert!(matches!(token.decode(), Decoded::Invalid));
}

#[test]
fn keeps_exact_results() {
    for (raw, error) in [
        (i32::MIN, false),
        (-i32::MAX, true),
        (-1, true),
        (0, false),
        (1, false),
        (i32::MAX, false),
    ] {
        let value = i32::native(raw);
        assert_eq!(value.is_error(), error);
        match value.bytes() {
            Err(returned) => {
                assert_eq!(raw, i32::MIN);
                assert_eq!(returned.word(), raw);
            }
            Ok(Err(code)) => assert_eq!(code.code().get(), -raw),
            Ok(Ok(bytes)) => {
                assert_eq!(bytes.get(), raw as u32);
            }
        }
        match value.unit() {
            Err(returned) => {
                assert!(raw == i32::MIN || raw > 0);
                assert_eq!(returned.word(), raw);
            }
            Ok(Err(code)) => assert_eq!(code.code().get(), -raw),
            Ok(Ok(())) => assert_eq!(raw, 0),
        }
        if let complete::Decode::Value(value) = value.decode() {
            assert_eq!(value.get() == 0, raw == 0);
        }
    }
}

#[test]
fn keeps_cancel_classes() {
    for (raw, canceled, aborted) in [
        (-libc::ENOENT, true, false),
        (-libc::EALREADY, true, false),
        (-libc::ECANCELED, true, true),
        (0, false, false),
        (1, false, false),
        (-libc::EIO, false, false),
        (i32::MIN, false, false),
    ] {
        let value = i32::native(raw);
        for (result, expected) in [(value.canceled(), canceled), (value.aborted(), aborted)] {
            assert_eq!(result.is_ok(), expected);
            if let Err(returned) = result {
                assert_eq!(returned.word(), raw);
            }
        }
    }
    assert!(matches!(
        (-libc::ECANCELED).native().unit(),
        Ok(Err(Errno::CANCELED))
    ));
}

#[test]
fn keeps_shutdown_mask() {
    for bits in [
        libc::POLLIN,
        libc::POLLHUP,
        libc::POLLRDHUP,
        libc::POLLIN | libc::POLLHUP,
        libc::POLLIN | libc::POLLRDHUP,
        libc::POLLHUP | libc::POLLRDHUP,
        libc::POLLIN | libc::POLLHUP | libc::POLLRDHUP,
    ] {
        let value = i32::from(bits).native();
        assert!(value.shutdown().is_ok());
        assert!(value.stopped().is_ok());
    }
    for raw in [
        0,
        i32::from(libc::POLLIN | libc::POLLERR),
        i32::from(libc::POLLOUT),
        i32::MAX,
        i32::MIN,
        -libc::EIO,
        -libc::ECANCELED,
    ] {
        let value = i32::native(raw);
        let stopped = if raw == -libc::ECANCELED {
            Ok(())
        } else {
            Err(raw)
        };
        assert_eq!(value.shutdown().map_err(Rejected::word), Err(raw));
        assert_eq!(value.stopped().map_err(Rejected::word), stopped);
    }
}
