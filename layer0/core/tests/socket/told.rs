#[test]
fn serve() {
    use dope::socket::option::Period;
    use dope_sys::socket::option::Source as _;
    use libc::{SO_KEEPALIVE, TCP_KEEPCNT, TCP_KEEPINTVL};
    let alive = (libc::SOL_SOCKET, SO_KEEPALIVE);
    let [nodelay, unsent, idle, again, count] = [
        libc::TCP_NODELAY,
        native::Host::UNSENT,
        native::Host::IDLE,
        TCP_KEEPINTVL,
        TCP_KEEPCNT,
    ]
    .map(|name| (libc::IPPROTO_TCP, name));
    let [long, short] = [Period::fixed::<300>(), Period::fixed::<10>()].map(Some);
    for (period, told) in [
        (None, &[(nodelay, 1), (unsent, 32_768), (alive, 0)][..]),
        (
            long,
            &[
                (unsent, 32_768),
                (alive, 1),
                (idle, 300),
                (again, 60),
                (count, 3),
            ],
        ),
        (short, &[(idle, 10), (again, 10)]),
    ] {
        use crate::accept;
        use dope::socket::option::Set;
        let (stream, _peer) = accept(&Set::serve(period));
        for (option, value) in told {
            assert_eq!(crate::read(&stream, *option), *value, "{option:?}");
        }
    }
}

#[test]
fn dial() {
    use dope_sys::socket::{Domain, Prepare as _};
    for domain in [Domain::Inet4, Domain::Inet6, Domain::Unix] {
        use libc::SO_OOBINLINE;
        let file = native::Host::dial(domain).expect("dial");
        assert_eq!(crate::read(&file, (libc::SOL_SOCKET, SO_OOBINLINE)), 1);
        if domain != Domain::Unix {
            let nodelay = (libc::IPPROTO_TCP, libc::TCP_NODELAY);
            assert_eq!(crate::read(&file, nodelay), 1);
        }
    }
}
