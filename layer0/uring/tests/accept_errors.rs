pub mod common;

use dope_sys::{
    Errno,
    io::socket::accept::{Batch as _, Source as _},
};
use dope_uring::Backend;

#[test]
fn classifies_failures() {
    for (code, retry) in [
        (libc::EINTR, true),
        (libc::ECONNABORTED, true),
        (libc::EAGAIN, true),
        (libc::ENETDOWN, true),
        (libc::EPROTO, true),
        (libc::ENOPROTOOPT, true),
        (libc::EHOSTDOWN, true),
        (libc::ENONET, true),
        (libc::EHOSTUNREACH, true),
        (libc::EOPNOTSUPP, true),
        (libc::ENETUNREACH, true),
        (libc::EMFILE, false),
        (libc::ENFILE, false),
        (libc::ENOMEM, false),
        (libc::ENOBUFS, false),
        (libc::EBADF, false),
        (libc::EINVAL, false),
        (libc::ECANCELED, false),
    ] {
        let error = Errno::try_from(code).expect("native errno");
        assert_eq!(Backend::is_retryable(error), retry, "{error:?}");
        assert_eq!(Backend::can_defer(error), code == libc::ENFILE, "{error:?}");
        assert_eq!(
            Backend::is_resource(error),
            matches!(
                code,
                libc::EMFILE | libc::ENFILE | libc::ENOMEM | libc::ENOBUFS
            ),
            "{error:?}"
        );
    }
}

#[test]
fn retry_emfile() {
    use std::{
        net::{Ipv4Addr, TcpListener, TcpStream},
        os::fd::{AsFd as _, AsRawFd as _},
    };

    use common::ring::seccomp::Filter;
    use dope::runtime::process;
    use dope_sys::io::socket::addr::Output;
    use dope_sys::thread::Join;

    Join::scope(
        || {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("listener");
            listener.set_nonblocking(true).expect("nonblocking");
            let limited = listener.try_clone().expect("second descriptor");
            let client = TcpStream::connect(listener.local_addr().expect("listen address"))
                .expect("pending connection");
            let permit = Backend::batch().expect("batch accept");
            Filter::Accept(limited.as_raw_fd())
                .install()
                .expect("deny accept on one descriptor");
            assert!(matches!(
                Backend::accept(permit, limited.as_fd(), Output::NONE),
                Err(Errno::TOO_MANY_FILES)
            ));
            let fd = Backend::accept(permit, listener.as_fd(), Output::NONE)
                .expect("queued connection survives EMFILE");
            assert_eq!(
                TcpStream::from(fd).peer_addr().expect("accepted peer"),
                client.local_addr().expect("original peer")
            );
            assert!(matches!(
                Backend::accept(permit, listener.as_fd(), Output::NONE),
                Err(error) if error.is_block()
            ));
        },
        process::STACK,
        |join| join.finish(),
    )
    .expect("isolated accept failure");
}
