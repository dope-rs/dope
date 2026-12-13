use std::{mem, num};

use dope_sys::{
    io::reactor::complete::{
        self,
        message::{Cut, Error, Region},
    },
    probe::receive::{Corrupt, Failure, Receive as _},
    ring::cqe::outcome::{Outcome, Returned},
    table::token::Encoded,
};
use o3::base::num::bounded;

use crate::common::cleanup::Host;

const PREFIX: usize = 16;
use dope_uring::reactor::buffers::probe::Payload;
use dope_uring::reactor::cq::message::Output;

#[test]
fn control_word() {
    use dope_sys::table::token::{self, Codec as _, Context as _, frame::Decode as _};
    use token::{Decoded, frame};

    type Token = Encoded<Host>;
    type Frame = <Token as token::Codec>::Frame;

    for raw in [0, 1, 255, 1 << 56, 248 << 56, 250 << 56, 254 << 56] {
        assert_eq!(Frame::from_raw(raw).map(frame::Decode::control), Err(raw));
    }
    let key = num::NonZero::<u64>::MIN;
    assert!(matches!(Token::flight(key).decode(), Decoded::Flight(found) if found == key));
    let decode = <Token as complete::Token>::decode;
    for tag in [245_u64, 247] {
        let token = decode((tag << 56) | key.get());
        assert!(matches!(token.decode(), Decoded::Flight(found) if found == key));
        assert!(matches!(decode(tag << 56).decode(), Decoded::Invalid));
    }
    for raw in [
        246_u64 << 56,
        (246_u64 << 56) | key.get(),
        (248_u64 << 56) | key.get(),
        (249_u64 << 56) | (1_u64 << 24),
    ] {
        assert!(matches!(decode(raw).decode(), Decoded::Invalid));
    }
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
fn message_truncation() {
    let mut storage = [0; PREFIX + 4 + 4 + 8];
    storage[..PREFIX].copy_from_slice([0, 5, 0, 0].map(u32::to_ne_bytes).as_flattened());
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
    let storage = &mut storage[..PREFIX + 4 + 4 + 3];
    storage[..PREFIX].copy_from_slice(
        [0, 0, 9, libc::MSG_TRUNC as u32]
            .map(u32::to_ne_bytes)
            .as_flattened(),
    );
    let output = Output::<4, 4>::parse(storage).expect("flag proves payload truncation");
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
        let value = Outcome::new(i32::from(bits));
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
        -libc::ENOTCONN,
        -libc::ECANCELED,
    ] {
        let value = Outcome::new(raw);
        let stopped = if raw == -libc::ECANCELED {
            Ok(())
        } else {
            Err(Returned::from(value))
        };
        assert_eq!(value.shutdown(), Err(Returned::from(value)));
        assert_eq!(value.stopped(), stopped);
    }
}
