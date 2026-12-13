use {
    crate::common::{
        manifold::listener::{
            probes::{Allocation, Runtime, Wire},
            trace::Active,
        },
        scenario::case::{Failure, Listener},
    },
    dope_core::{
        Backend, Errno,
        dope_sys::io::socket::{
            Domain, Fresh,
            accept::Batch as _,
            addr::{self, Source as _},
        },
        io::socket,
    },
    dope_manifold::{
        app::env::{Bundle, quota::Standard},
        network::{listener::native, wire::Identity},
        timing::Throughput,
    },
    dope_net::unix::Unix,
    dope_test::{
        harness::{
            signals::{Gate, Progress as _},
            support::file::Directory,
        },
        turn::Reach as _,
    },
    std::{
        cell::Cell,
        io::ErrorKind,
        os::{
            fd::AsFd as _,
            unix::{ffi::OsStrExt as _, net::UnixStream},
        },
    },
};
#[test]
fn serves_paths() {
    serves::<native::Fixed>("f");
    serves::<native::Ordinary>("o");
}

fn serves<N: native::Listen<Unix>>(tag: &str) {
    let root = Directory::try_new(tag, |result| result.expect("fixture directory cleanup"))
        .expect("socket directory");
    let path = root.path().join("l");
    let addr = socket::Unix::from_path(&path).expect("Unix address");
    let app = Allocation::<N>::new(false);
    let [accepted, closed] = [&app.accepted, &app.closed].map(Clone::clone);
    let result = Listener::unix::<8>(addr)
        .run::<Bundle<Unix, Wire, Throughput, Throughput, Standard, N>, _, _, _>(
            app,
            Runtime(Cell::new(false)),
            |case| {
                let peer = UnixStream::connect(&path).expect("connect Unix peer");
                case.reach(&accepted, 1);
                drop(peer);
                case.reach(&closed, 1);
            },
        );
    if N::ORDINARY && Backend::batch().is_none() {
        use dope_core::io::socket::raw::BindError;
        use dope_manifold::app::creation::Error;
        assert!(matches!(
            result,
            Err(Failure::Install(Error::OrdinaryListener(
                BindError::Unsupported
            )))
        ));
        assert_eq!([accepted.hits(), closed.hits()], [0; 2]);
        return;
    }
    result.expect("listener lifecycle");
    assert_eq!([accepted.hits(), closed.hits()], [1; 2]);

    let adopted = root.path().join("b");
    let client = root.path().join("p");
    let local = socket::Unix::from_path(&adopted).expect("bound address");
    let target =
        addr::Unix::from_path::<Backend>(adopted.as_os_str().as_bytes()).expect("listener address");
    let name = client.as_os_str().as_bytes();
    let mut setup = Listener::unix::<8>(addr);
    setup.bound = Some(local.listen().expect("prebind Unix listener"));
    let expected = Cell::new(None);
    let active = Gate::new();
    let app = Active::<N, _> {
        _native: Default::default(),
        gate: active.clone(),
        peer: &expected,
    };
    setup
        .run::<Bundle<Unix, Identity, Throughput, Throughput, Standard, N>, _, _, _>(
            app,
            Identity,
            |case| {
                assert!(case.inspect().local_addr() == local);
                for peer in [
                    addr::Peer::Unnamed,
                    addr::Peer::Path(name),
                    addr::Peer::Abstract(name),
                ] {
                    let source = match peer {
                        addr::Peer::Unnamed => None,
                        addr::Peer::Path(bytes) => Some(addr::Unix::from_path::<Backend>(bytes)),
                        addr::Peer::Abstract(bytes) if Backend::UNIX_ABSTRACT => {
                            Some(addr::Unix::from_name::<Backend>(bytes))
                        }
                        addr::Peer::Abstract(_) => continue,
                    };
                    let fresh = Fresh::<Backend>::open(Domain::Unix).expect("peer socket");
                    if let Some(source) = source {
                        fresh
                            .bind(source.expect("peer address").as_addr())
                            .expect("bind peer");
                    }
                    let socket = fresh.into_fd();
                    expected.set(Some(peer));
                    target
                        .as_addr()
                        .try_connect::<Backend, Errno>(socket.as_fd())
                        .expect("connect peer");
                    case.reach(&active, active.hits() + 1);
                    assert!(expected.take().is_none());
                }
            },
        )
        .expect("adopted listener lifecycle");

    for path in [path, adopted] {
        assert!(path.exists());
        assert_eq!(
            UnixStream::connect(&path)
                .err()
                .expect("retired listener")
                .kind(),
            ErrorKind::ConnectionRefused
        );
    }
}

#[test]
fn ordinary_adopts_options() {
    use dope_core::{
        dope_sys::io::socket::option::Source as _,
        driver::{
            route::{KeyTag, Tag, indices::SlotIndex},
            schedule::ready::wake::stream::Range,
        },
        io::socket::{option::Buffer, raw::Stream},
    };
    use dope_manifold::app::receive::{Borrowed, Delivery};
    use dope_net::unix::StreamConfig;
    use dope_test::harness::Executor;
    use o3::{base::num::Epoch, mem::slot};
    use std::mem::MaybeUninit;

    if Backend::batch().is_none() {
        return;
    }
    type Route = KeyTag<0>;
    type Environment = Bundle<Unix, Identity, Throughput, Throughput, Standard, native::Ordinary>;
    let root = Directory::try_new("s", |result| result.expect("fixture directory cleanup"))
        .expect("socket directory");
    let path = root.path().join("b");
    let address = socket::Unix::from_path(&path).expect("address");
    let settings = Listener::<Delivery<Borrowed, false, false>, Unix>::unix::<1>(address)
        .settings::<Route, Environment>()
        .expect("stream settings");
    Executor::audit(settings, [Route::ROUTE], |session, _: &mut (), _| {
        let owner = session.driver().driver_ref();
        let range = Range::<Route>::get(owner).expect("stream range");
        let bound = address.listen().expect("prebind");
        let peer = UnixStream::connect(&path).expect("queued before adoption");
        let default = Backend::get_option::<{ libc::SO_SNDBUF }, Errno>(peer.as_fd())
            .expect("default send buffer");
        let size = if default > 16384 { 4096 } else { 32768 };
        Backend::set_option::<Errno>(peer.as_fd(), libc::SOL_SOCKET, libc::SO_SNDBUF, &size)
            .expect("reference send buffer");
        let expected = Backend::get_option::<{ libc::SO_SNDBUF }, Errno>(peer.as_fd())
            .expect("effective send buffer");
        assert_ne!(default, expected);
        let (server, local) = <native::Ordinary as native::Listen<Unix>>::bind::<Route>(
            session.driver(),
            native::Source::Adopt(bound),
            StreamConfig {
                send_buffer_size: Some(Buffer::try_from(size as usize).expect("buffer size")),
                ..Default::default()
            },
            range,
        )
        .expect("ordinary adoption");
        assert!(local == address);
        let target = owner
            .targets::<Route>()
            .bind(SlotIndex::ZERO, Epoch::INITIAL);
        let accepted = server.accept(addr::Output::NONE).expect("accept");
        let mut place = MaybeUninit::uninit();
        let socket = server
            .try_install(accepted, target, slot::Vacant::new(&mut place))
            .map_err(|(error, _)| error)
            .expect("ready row");
        server.tune(&socket).expect("socket options");
        let applied = Backend::get_option::<{ libc::SO_SNDBUF }, Errno>(socket.as_fd())
            .expect("accepted send buffer");
        assert_eq!(applied, expected);
        Stream::retire(socket).expect("retire accepted stream");
        server.close().expect("retire listener");
    });
}

#[test]
fn rejects_peer_family() {
    use crate::common::manifold::{
        listener::{
            Native,
            terminal::{
                Ingress, Probe,
                wire::{self, Event, Mode},
            },
        },
        root::Until,
    };
    use dope_core::executor::root::Runner as _;
    use dope_manifold::app::{
        env::quota::PerIp,
        receive::{Borrowed, Delivery},
    };
    use dope_test::harness::GUARD;
    use std::{io::Read as _, net::SocketAddr, rc::Rc};

    let root = Directory::try_new("u", |result| result.expect("fixture directory cleanup"))
        .expect("socket directory");
    let local = SocketAddr::from(([127, 0, 0, 1], 0));
    let path = root.path().join(local.to_string());
    let bound = socket::Unix::from_path(&path)
        .expect("Unix address")
        .listen()
        .expect("listen");
    let mut setup =
        Listener::<Delivery<Borrowed, false, true>, Native>::new::<1>(Default::default())
            .per_ip(PerIp::fixed::<1>());
    setup.bound = Some(Native::Unix(bound, local));
    let wire = wire::Probe::new(Mode::FailOnEof);
    let app = Probe::<false> {
        wire: &wire,
        ingress: Ingress::Hold,
    };
    setup
        .run::<Bundle<Native, wire::Wire, Throughput>, _, _, _>(app, Rc::clone(&wire), |case| {
            let peer = UnixStream::connect(&path).expect("connect");
            peer.set_nonblocking(true).expect("nonblocking peer");
            let actual =
                addr::Addr::local::<Backend, Errno>(peer.as_fd(), &mut addr::Storage::empty())
                    .expect("peer address")
                    .parts()
                    .1
                    .get();
            let eof = Until(|| match (&peer).read(&mut [0]) {
                Err(error)
                    if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) =>
                {
                    false
                }
                result => {
                    assert_eq!(result.expect("read peer"), 0);
                    true
                }
            });
            case.run_turns(GUARD, eof).expect("descriptor released");
            assert_eq!(case.inspect().len().get(), 0);
            assert_eq!(
                wire.events.take(),
                [Event::Peer(addr::Error::Unsupported {
                    family: libc::AF_UNIX,
                    actual,
                })]
            );
        })
        .expect("listener lifecycle");
}
