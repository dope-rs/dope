use {
    common::{
        manifold::listener::probes::{Allocation, Runtime, Wire},
        scenario::case::Listener,
    },
    dope_core::io::socket,
    dope_manifold::{
        app::env::{Bundle, quota::Standard},
        network::listener::native,
        timing::Throughput,
    },
    dope_net::unix::Unix,
    dope_test::{
        fibers::Reach as _,
        harness::{signals::Progress as _, support::file::Directory},
    },
    std::{cell::Cell, os::unix::net::UnixStream, path::Path},
};

pub mod common;

#[test]
fn fixed_serves_path() {
    serves::<native::Fixed>("fixed");
}

#[test]
fn ordinary_serves_path() {
    serves::<native::Ordinary>("ordinary");
}

fn serves<N: native::Listen<Unix>>(tag: &str) {
    let root = Directory::try_with(Path::new(env!("CARGO_TARGET_TMPDIR")), tag, |result| {
        result.expect("fixture directory cleanup")
    })
    .expect("socket directory");
    let path = root.path().join("listen");
    let addr = socket::Unix::from_path(&path).expect("Unix address");
    let app = Allocation::<N>::new(false);
    let [accepted, closed] = [&app.accepted, &app.closed].map(Clone::clone);
    Listener::unix::<8>(addr)
        .run::<Bundle<Unix, Wire, Throughput, Throughput, Standard, N>, _, _, _>(
            app,
            Runtime(Cell::new(false)),
            |case| {
                let peer = UnixStream::connect(&path).expect("connect Unix peer");
                case.reach(&accepted, 1);
                drop(peer);
                case.reach(&closed, 1);
            },
        )
        .expect("listener lifecycle");
    assert_eq!([accepted.hits(), closed.hits()], [1; 2]);
}
