use dope::socket;
use dope_sys::socket::addr;

fn path(text: &str) -> addr::Path {
    socket::Unix::try_from(std::path::Path::new(text))
        .err()
        .expect("no path for a socket")
}

/// the sentences that an operator reads when a server does not start
#[test]
fn causes() {
    use dope::{
        limit::Refuse,
        socket::{Op, install},
    };
    use dope_sys::{
        kernel,
        socket::{Create, option::Failure},
    };
    let long = "a".repeat(167);
    let bind = |code: kernel::Error| install::Error::Bind(code.into());
    let causes = [
        (
            bind(kernel::Error::EADDRINUSE),
            "somebody listens there already",
        ),
        (
            bind(kernel::Error::EACCES),
            "permission denied: a port below 1024 needs CAP_NET_BIND_SERVICE \
             (systemd: AmbientCapabilities=), a socket's file the right to write into its folder",
        ),
        (
            bind(kernel::Error::EADDRNOTAVAIL),
            "this host has no such address",
        ),
        (bind(kernel::Error::ENOENT), "its folder is not there"),
        (
            bind(kernel::Error::ENOTDIR),
            "Not a directory (os error 20)",
        ),
        (
            install::Error::File,
            "a file that is no socket stands there",
        ),
        (
            install::Error::Left,
            "the socket of a server that is gone stands there, \
             and its folder cannot be locked (flock): remove it by hand",
        ),
        (
            install::Error::Open(Create::Socket(kernel::Error::EMFILE)),
            "no socket: Too many open files (os error 24)",
        ),
        (
            install::Error::Option(Failure::from(kernel::Error::EINVAL)),
            "an option of the socket is refused: Invalid argument (os error 22)",
        ),
        (
            install::Error::System {
                op: Op::Steer,
                fault: kernel::Error::EPERM,
            },
            "SO_ATTACH_REUSEPORT_CBPF: Operation not permitted (os error 1)",
        ),
    ];
    for (cause, text) in causes {
        assert_eq!(cause.to_string(), text);
    }
    let most = socket::Unix::try_from(std::path::Path::new(&long))
        .err()
        .expect("long")
        .to_string();
    assert!(most.starts_with("its path has 167 letters, 10") && most.ends_with(" are allowed"));
    assert_eq!(path("").to_string(), "its path is empty");
    assert_eq!(
        path("ab\0c").to_string(),
        "its path has a NUL behind 2 letters"
    );
    let short = Refuse::Short {
        need: 21,
        limit: 10,
    };
    let text = "21 are needed, this process may have 10 (ulimit -n, LimitNOFILE=)";
    assert_eq!(short.to_string(), text);
}
