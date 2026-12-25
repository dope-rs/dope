use dope::native;
use dope_fiber::{
    Service as _,
    file::{self, pipe},
    several,
};
use dope_quic::{app, fiber};
use dope_tls::rustls::{self, pki_types, version};
use std::{cell, net, time};

const fn limits(streams: u16, data: u32, datagram: u16) -> app::Limits {
    use dope::timer::Span;
    app::Limits {
        streams: [streams, 0],
        data: [data; 2],
        datagram,
        idle: Span::ms(20_000),
    }
}

/// what a node lets its guests do
struct Guest;
/// what it lets the one do whom it dials
struct Hub;
struct Far;

impl fiber::Terms for Guest {
    const LIMITS: app::Limits = limits(1, 65536, 1150);
}

impl fiber::Terms for Hub {
    const LIMITS: app::Limits = limits(2, 16384, 1200);
}

impl fiber::Terms for Far {
    const LIMITS: app::Limits = limits(4, 1 << 20, 1200);
}

type Node = fiber::Socket<Guest, Hub, 2, 4>;
type Peer = fiber::Socket<Far, Far, 8, 4>;

fn cert<'a>() -> pki_types::CertificateDer<'a> {
    use dope_tls::rustls::pki_types::pem::PemObject;
    pki_types::CertificateDer::from_pem_slice(dope_test::Cert::TEXT.as_bytes()).expect("cert")
}

fn config() -> fiber::Config {
    use dope_quic::fiber::Serve;
    use dope_tls::rustls::{
        ServerConfig,
        pki_types::{PrivateKeyDer, pem::PemObject},
    };
    let key = PrivateKeyDer::from_pem_slice(dope_test::Cert::KEY.as_bytes());
    let mut tls = ServerConfig::builder_with_provider(dope_tls::Server::provider().into())
        .with_protocol_versions(&[&version::TLS13])
        .expect("TLS 1.3")
        .with_no_client_auth()
        .with_single_cert(vec![cert()], key.expect("key"))
        .expect("a pair");
    tls.alpn_protocols = vec![b"test".to_vec()];
    fiber::Config {
        bind: (net::Ipv4Addr::LOCALHOST, 0).into(),
        serve: Some(Serve {
            tls,
            secret: b"a secret of the test".to_vec().into(),
        }),
    }
}

fn target(path: net::SocketAddr, alpn: &[u8]) -> fiber::Target {
    use dope_tls::rustls::ClientConfig;
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert()).expect("root");
    let mut tls = ClientConfig::builder_with_provider(dope_tls::Server::provider().into())
        .with_protocol_versions(&[&version::TLS13])
        .expect("TLS 1.3")
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![alpn.to_vec()];
    fiber::Target {
        path,
        name: net::Ipv4Addr::LOCALHOST.into(),
        caller: tls.try_into().expect("fit for QUIC"),
    }
}

/// all that comes, up to its end
#[dope_fiber::fiber]
async fn all(come: &mut pipe::Come) -> Result<Vec<u8>, file::pipe::Cut> {
    let mut all = Vec::new();
    while let Some(bytes) = come.read().await? {
        all.extend_from_slice(&bytes);
    }
    Ok(all)
}

/// says back what it hears on every stream, until the connection is over
#[dope_fiber::fiber]
async fn echo(conn: &fiber::Conn) -> fiber::Over {
    use dope_fiber::several::Group;
    use std::pin::pin;
    let mut streams = pin!(Group::<_, 4>::default());
    loop {
        match streams.as_mut().beside(conn.accept()).await {
            several::Either::Left((Ok(pipe), place)) => place.insert(back(pipe)),
            several::Either::Left((Err(over), _)) => return over,
            several::Either::Right(()) => {}
        }
    }
}

#[dope_fiber::fiber]
async fn back(pipe::Pipe { mut come, mut out }: pipe::Pipe) {
    while let Ok(Some(bytes)) = come.read().await {
        if out.send(bytes).await.is_err() {
            return;
        }
    }
    let _ = out.finish();
}

/// a question on a stream of its own, and the answer
#[dope_fiber::fiber]
async fn ask(conn: &fiber::Conn, text: &[u8]) -> Result<Vec<u8>, file::pipe::Cut> {
    let pipe::Pipe { mut come, mut out } = conn.open();
    out.send(text).await?;
    let over = out.finish();
    let heard = all(&mut come).await?;
    over.await?;
    Ok(heard)
}

const SHORT: time::Duration = time::Duration::from_millis(200);

struct Roles;

#[dope_fiber::service]
impl Roles {
    async fn serve(&mut self, node: Node, far: Peer) {
        // a guest of the node may do one thing at a time
        let to = target(node.local(), b"test");
        let (one, other) = (far.dial(&to), node.accept()).join().await;
        let one = one.expect("a guest");
        let (mut first, mut second) = (one.open(), one.open());
        first.out.send(b"one").await.expect("sent");
        second.out.send(b"two").await.expect("sent");
        let mut heard = other.accept().await.expect("a stream");
        assert_eq!(
            heard.come.read().into_owned().await,
            Ok(Some(b"one".to_vec()))
        );
        assert_eq!(one.room(), 1150 - 3, "what the node takes of a guest");
        let next = other.accept().timeout(SHORT).await;
        assert!(
            matches!(next, Err(fiber::Over::Late)),
            "one stream at a time"
        );
        let _ = first.out.finish();
        let _ = heard.out.finish();
        assert_eq!(all(&mut heard.come).await, Ok(Vec::new()));
        assert_eq!(all(&mut first.come).await, Ok(Vec::new()));
        let mut heard = other.accept().await.expect("the other stream");
        assert_eq!(
            heard.come.read().into_owned().await,
            Ok(Some(b"two".to_vec()))
        );

        // it has two places: one for the guest's stream, and one of its own
        let mut own = other.open();
        own.out.send(b"own").await.expect("sent");
        let mut heard = one.accept().await.expect("a stream of the node");
        assert_eq!(
            heard.come.read().into_owned().await,
            Ok(Some(b"own".to_vec()))
        );

        // whom the node dials may do two, and send larger datagrams
        let to = target(far.local(), b"test");
        let (hub, guest) = (node.dial(&to), far.accept()).join().await;
        let hub = hub.expect("a connection");
        let (mut first, mut second) = (guest.open(), guest.open());
        first.out.send(b"three").await.expect("sent");
        second.out.send(b"four").await.expect("sent");
        for text in [&b"three"[..], b"four"] {
            let mut heard = hub.accept().await.expect("a stream");
            assert_eq!(
                heard.come.read().into_owned().await,
                Ok(Some(text.to_vec()))
            );
        }
        assert!(guest.room() > 1150, "{}", guest.room());
        assert_eq!(
            all(&mut hub.open().come).await,
            Err(file::pipe::Cut::Lost),
            "both places are his"
        );

        // each hears with which code the other goes, and who is gone holds no place
        one.close(7);
        assert_eq!(one.closed().await, fiber::Over::Local);
        assert_eq!(other.closed().await, fiber::Over::Peer(7));
        drop(hub);
        assert_eq!(guest.closed().await, fiber::Over::Peer(0));
    }
}

#[test]
fn roles() {
    let config = config();
    let end = Roles.run::<native::Engine, (), 1>((&config, &config));
    end.expect("a service");
}

struct Calls;

#[dope_fiber::service]
impl Calls {
    async fn serve(&mut self, one: fiber::Socket<(), Far, 8, 1>, far: Peer) {
        use std::net::UdpSocket;
        // nobody answers there: given up, the only place is free again
        let deaf = UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("a socket");
        let nobody = target(deaf.local_addr().expect("an address"), b"test");
        for _ in 0..3 {
            let end = one.dial(&nobody).timeout(SHORT).await;
            assert!(matches!(end, Err(fiber::Over::Late)));
        }
        let to = target(far.local(), b"test");
        let (conn, guest) = (one.dial(&to), far.accept()).join().await;
        let conn = conn.expect("a connection");
        assert!(
            matches!(one.dial(&to).await, Err(fiber::Over::Full)),
            "one place"
        );

        // a stream that is left behind a message is taken back, one that is unread is stopped
        let work = speak(&conn, &guest);
        work.await;
        guest.close(9);
        assert_eq!(conn.closed().await, fiber::Over::Peer(9));
        drop(conn);

        // who speaks no protocol of ours is refused by the other side
        let wrong = target(far.local(), b"other");
        let end = one.dial(&wrong).await;
        assert!(
            matches!(end, Err(fiber::Over::Refused(0x178))),
            "{:?}",
            end.err()
        );
        // and the program of that side hears it in its log
        assert_eq!(
            dope_test::Told::said(),
            [
                "warn QUIC: a guest did not get in, from 127.0.0.1: no application protocol in common"
            ]
        );
    }
}

#[dope_fiber::fiber]
async fn speak(conn: &fiber::Conn, guest: &fiber::Conn) {
    let mut pipe = conn.open();
    pipe.out.send(b"half").await.expect("sent");
    let mut heard = guest.accept().await.expect("a stream");
    assert_eq!(
        heard.come.read().into_owned().await,
        Ok(Some(b"half".to_vec()))
    );
    drop(pipe.out);
    assert_eq!(heard.come.read().await, Err(file::pipe::Cut::Code(0)));
    assert_eq!(heard.out.send(b"late").await, Err(file::pipe::Cut::Code(0)));

    // a megabyte each way, on four streams at once
    let text: Vec<u8> = (0..1 << 20).map(|at: u32| (at % 251) as u8).collect();
    let asks = (
        ask(conn, &text),
        ask(conn, &text),
        ask(conn, &text),
        ask(conn, &text),
    );
    let work = asks.join().select(echo(guest)).await;
    let several::Either::Left((one, two, three, four)) = work else {
        panic!("the connection is over");
    };
    for heard in [one, two, three, four] {
        assert!(
            heard.as_ref() == Ok(&text),
            "{:?}",
            heard.map(|it| it.len())
        );
    }
}

#[test]
fn calls() {
    let config = config();
    let dials = fiber::Config {
        serve: None,
        ..config.clone()
    };
    let end = Calls.run::<native::Engine, dope_test::Told, 1>((&dials, &config));
    end.expect("a service");
}

struct Only;

#[dope_fiber::service]
impl Only {
    async fn serve(&mut self, near: Peer, far: fiber::Socket<Far, (), 8, 1>) {
        let to = target(far.local(), b"test");
        let (conn, guest) = (near.dial(&to), far.accept()).join().await;
        let conn = conn.expect("a connection");
        let end = near.dial(&to).timeout(SHORT).await;
        assert!(
            matches!(end, Err(fiber::Over::Refused(2))),
            "its only place is taken"
        );
        // a guest of the far door, and none of our own, though we serve as well
        assert_eq!(
            dope_test::Told::said(),
            ["warn QUIC: a guest did not get in, from 127.0.0.1: the only connection is taken"]
        );
        drop((conn, guest));
    }
}

#[test]
fn only() {
    let config = config();
    let end = Only.run::<native::Engine, dope_test::Told, 1>((&config, &config));
    end.expect("a service");
}

struct Roads;

#[dope_fiber::service]
impl Roads {
    async fn serve(&mut self, near: Peer, far: Peer) {
        // the two never meet on the wire: their packets go by hand
        let (there, back) = (near.detour(far.local()), far.detour(near.local()));
        let to = target(far.local(), b"test");
        let count = cell::Cell::new(0);
        let relay = relay(&there, &back, &count);
        let (conn, guest) = {
            let calls = (near.dial(&to), far.accept()).join();
            let several::Either::Left(both) = calls.select(relay).await else {
                panic!("a relay without an end")
            };
            both
        };
        let conn = conn.expect("a connection");
        let text = vec![b'x'; 300_000];
        let talk = answers(&conn, &guest, &text);
        let several::Either::Left(()) = talk.select(self::relay(&there, &back, &count)).await
        else {
            panic!("a relay without an end")
        };
        assert!(count.get() > 400, "{} packets by hand", count.get());

        // the detours end, and the connection goes on by itself
        drop((there, back));
        answers(&conn, &guest, &text).await;

        // beside QUIC on the same sockets
        near.send(far.local(), b"\x00hello".to_vec()).expect("room");
        assert_eq!(far.recv().await, (near.local(), b"\x00hello".to_vec()));

        // datagrams within the connection
        conn.send(vec![b'd'; 1000]).expect("room");
        assert_eq!(guest.recv().await, Ok(vec![b'd'; 1000]));
    }
}

#[dope_fiber::fiber]
async fn relay(there: &fiber::Detour, back: &fiber::Detour, count: &cell::Cell<usize>) {
    loop {
        // what finds no room is lost, as on any road
        let _ = match there.next().select(back.next()).await {
            several::Either::Left(packet) => back.give(&packet),
            several::Either::Right(packet) => there.give(&packet),
        };
        count.set(count.get() + 1);
    }
}

#[dope_fiber::fiber]
async fn answers(conn: &fiber::Conn, guest: &fiber::Conn, text: &[u8]) {
    let several::Either::Left(heard) = ask(conn, text).select(echo(guest)).await else {
        panic!("the connection is over");
    };
    assert_eq!(heard.map(|heard| heard.len()), Ok(text.len()));
}

#[test]
fn roads() {
    let config = config();
    let end = Roads.run::<native::Engine, (), 1>((&config, &config));
    end.expect("a service");
}
