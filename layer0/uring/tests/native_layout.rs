use std::{fs, mem, os::fd::AsFd as _, process, time::Duration};

use dope_sys::{
    Errno,
    io::{
        file::{self, metadata},
        socket::{Domain, Socket as _, addr},
    },
};
use dope_uring::Backend;
use dope_uring::reactor::ring::enter::Timeout;

#[test]
fn cpu_bounds() {
    use dope_sys::thread::Thread as _;

    let expected: Vec<_> = Backend::current().expect("available CPUs").collect();
    let mut cpus = Backend::current().expect("same thread affinity");
    let mut expected = expected.into_iter();
    let mut front = true;
    while expected.len() != 0 {
        assert_eq!(cpus.len(), expected.len());
        assert_eq!(cpus.size_hint(), (expected.len(), Some(expected.len())));
        let actual = if front { cpus.next() } else { cpus.next_back() };
        let wanted = if front {
            expected.next()
        } else {
            expected.next_back()
        };
        assert_eq!(actual, wanted);
        front = !front;
    }
    assert_eq!(cpus.len(), 0);
    assert_eq!(cpus.size_hint(), (0, Some(0)));
    assert_eq!(cpus.next(), None);
    assert_eq!(cpus.next_back(), None);
    assert_eq!(cpus.next(), None);
}

#[test]
fn timeout_bounds() {
    let result = Timeout::try_from(Duration::new(1, 999_999_999));
    assert!(result.is_ok());
    let edge = Duration::new(i64::MAX as u64, 999_999_999);
    assert!(Timeout::try_from(edge).is_ok());

    let value = Duration::from_secs(i64::MAX as u64 + 1);
    let overflow = Timeout::try_from(value)
        .err()
        .expect("out-of-range timeout was accepted");
    assert_eq!(overflow.requested(), value);
}

#[test]
fn metadata_checks_result() {
    use std::os::fd::AsRawFd as _;

    type Metadata = <Backend as file::File>::Metadata;
    let file = fs::File::open(".").expect("package directory");
    let mut raw = mem::MaybeUninit::uninit();
    let output = unsafe {
        assert_eq!(
            libc::statx(
                file.as_raw_fd(),
                c"".as_ptr(),
                libc::AT_EMPTY_PATH,
                libc::STATX_TYPE | libc::STATX_SIZE | libc::STATX_INO,
                raw.as_mut_ptr(),
            ),
            0
        );
        raw.assume_init_mut()
    };
    let (kind, _, identity) = Metadata::decode(output).expect("native metadata");
    assert!(kind.is_dir());
    assert_eq!(
        identity,
        Some(
            <Backend as file::File>::metadata::<dope_sys::Errno>(file.as_fd())
                .expect("descriptor metadata")
                .identity()
        )
    );
    output.stx_mask &= !libc::STATX_INO;
    assert!(Metadata::decode(output).expect("type and size").2.is_none());
    let size = i64::MAX as u64 + 1;
    output.stx_size = size;
    assert_eq!(
        Metadata::decode(output),
        Err(metadata::Error::Overflow(size))
    );
    output.stx_mask &= !libc::STATX_TYPE;
    assert!(
        matches!(Metadata::decode(output), Err(metadata::Error::Missing(mask)) if mask.get() == libc::STATX_TYPE)
    );
}

#[test]
fn unix_abstract_extent() {
    let offset = mem::offset_of!(libc::sockaddr_un, sun_path);
    let maximum = mem::size_of::<libc::sockaddr_un>() - offset - 1;
    let mut bytes = [b'n'; mem::size_of::<libc::sockaddr_un>()];
    bytes[..4].copy_from_slice(&process::id().to_ne_bytes());
    bytes[4] = 0;
    let address = addr::Unix::from_name::<Backend>(&bytes[..maximum]);
    let address = address.expect("native abstract name limit");
    let socket = Backend::datagram::<Errno>(Domain::Unix).expect("abstract datagram socket");
    address
        .as_addr()
        .try_bind::<Backend, Errno>(socket.as_fd())
        .expect("bind binary abstract name");
    let mut storage = addr::Storage::empty();
    let local = addr::Addr::local::<Backend, Errno>(socket.as_fd(), &mut storage)
        .expect("native abstract address");
    let encoded = local.as_bytes();
    assert_eq!(encoded.len(), offset + 1 + maximum);
    let encoded = &encoded[offset..];
    assert_eq!(encoded[0], 0);
    assert_eq!(&encoded[1..], &bytes[..maximum]);
    assert!(matches!(
        addr::Unix::from_name::<Backend>(&bytes[..maximum + 1]),
        Err(addr::PathError::Length { actual, maximum: limit })
            if actual == maximum + 1 && limit == maximum
    ));
}
