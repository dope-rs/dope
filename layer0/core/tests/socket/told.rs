#[test]
fn serve() {
    use dope::socket::option::Period;
    let tcp = |name| (libc::IPPROTO_TCP, name);
    for (period, alive) in [
        (None, None),
        (Some(Period::fixed::<300>()), Some([300, 60])),
        (Some(Period::fixed::<10>()), Some([10, 10])),
    ] {
        use crate::{accept, read};
        use dope::socket::option::Set;
        use dope_sys::socket::option::Source as _;
        use libc::SO_KEEPALIVE;
        let set = Set::serve(period);
        let (stream, _peer) = accept(&set);
        assert!(crate::is_on(&stream, tcp(libc::TCP_NODELAY)));
        assert_eq!(read(&stream, tcp(native::Host::UNSENT)), 32_768);
        let is_alive = crate::is_on(&stream, (libc::SOL_SOCKET, SO_KEEPALIVE));
        assert_eq!(is_alive, alive.is_some());
        if let Some([idle, again]) = alive {
            use crate::door;
            use libc::{TCP_KEEPCNT, TCP_KEEPINTVL};
            // not every kernel hands this one on to the guest
            assert_eq!(read(&door(&set).0, tcp(native::Host::IDLE)), idle);
            assert_eq!(read(&stream, tcp(TCP_KEEPINTVL)), again);
            assert_eq!(read(&stream, tcp(TCP_KEEPCNT)), 3);
        }
    }
}

#[test]
fn dial() {
    use dope_sys::socket::{Domain, Prepare as _};
    for domain in [Domain::Inet4, Domain::Inet6, Domain::Unix] {
        use libc::SO_OOBINLINE;
        let file = native::Host::dial(domain).expect("dial");
        assert!(crate::is_on(&file, (libc::SOL_SOCKET, SO_OOBINLINE)));
        if domain != Domain::Unix {
            let nodelay = (libc::IPPROTO_TCP, libc::TCP_NODELAY);
            assert!(crate::is_on(&file, nodelay));
        }
    }
}
