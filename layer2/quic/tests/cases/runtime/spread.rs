use crate::common::{
    peer, recovery,
    retry::{BIND, ENDPOINT, Events},
    runtime::{gso, relay::NEGOTIATION},
    suite::{
        drive::{Step, once, wait_for},
        peers::tls,
    },
};
use aws_lc_rs::hmac;
use dope::{
    core::{
        dope_sys::io::reactor::event::Report as _,
        driver::route::Id,
        executor::{
            drive::clock::{Bound, Span},
            session::PROPAGATE,
        },
        io::datagram,
    },
    runtime::{civil, shutdown},
};
use dope_quic::{
    conn::{id, life::options::Options, scope::Access, wire::ingress::events},
    runtime::{
        endpoint::{client, config::Config, owner, server},
        mux::{
            Disposition,
            handler::{self, Change, Handler, writable},
        },
        receive, routing,
    },
    stream::release,
    wire::{
        frame,
        packet::{cid, long::retry},
    },
};
use dope_test::{
    alloc::Tracker,
    harness::{Executor, scenario::TIMEOUT},
    reclaim::Reports,
};
use o3::buffer::hold::evidence;
use std::{
    io,
    net::{SocketAddr, UdpSocket},
    pin::Pin,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    thread,
    time::{Duration, Instant},
};

const SECRET: [u8; 32] = [0x6b; 32];
const SEED: u8 = 0x47;
const QUIET: Duration = Duration::from_millis(100);
const LIFETIME: Duration = Duration::from_secs(30);

#[derive(Default)]
struct Shard {
    created: AtomicUsize,
    established: AtomicUsize,
    allocations: AtomicUsize,
}

struct Count<'a>(&'a Shard);

impl<'d> Handler<'d, 0, Vec<u8>, id::Driver<'d>> for Count<'_> {
    type Connection = ();
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) -> Result<(), handler::Rejected> {
        self.0.created.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn transition<'scope>(
        self: Pin<&'scope mut Self>,
        (): &'scope mut (),
        _: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
        change: Change<<id::Driver<'d> as id::Temporal>::Observation>,
    ) -> Disposition {
        if let Change::Established(_) = change {
            self.0.established.fetch_add(1, Ordering::Relaxed);
        }
        Disposition::Accept
    }
}

impl<'d> release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&mut Count<'_>> {
    type Mode = evidence::Off;
}

impl<'d, 'peer> events::Sink<id::Handle<id::Driver<'d>, 0>, &'peer SocketAddr>
    for Pin<&mut Count<'_>>
{
}

#[derive(Clone, Copy)]
struct Setup {
    rows: usize,
    address: Option<[u8; 32]>,
}

const PLAIN: Setup = Setup {
    rows: 64,
    address: None,
};

fn serve<P: routing::Placement>(
    binding: routing::Binding<'_, P>,
    tls: rustls::ServerConfig,
    setup: Setup,
    shard: &Shard,
    done: &AtomicBool,
) {
    let mut options = Options::default();
    if let Some(secret) = setup.address {
        options.security.validation(secret);
    }
    let plan = server::Plan::<0, receive::Copied>::new(
        binding,
        tls,
        options,
        Config {
            max_conns: setup.rows,
            packet_buffer_bytes: 2048,
            ..ENDPOINT
        },
    )
    .expect("shard plan");
    let settings = Events::settings(32, plan.as_ref()).expect("shard receive capacity");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let mut report = Reports::new(settings, [Id::fixed::<0>()]);
    Executor(source, settings)
        .try_run(&mut report, |core, domains, seed| {
            use crate::common::routes;
            let endpoint = plan
                .bind(Count(shard), core.driver(), routes(seed).0, domains)
                .expect("shard endpoint");
            PROPAGATE
                .run(core, endpoint, LIFETIME, |app| {
                    let bound: Bound<Span> = LIFETIME.into();
                    loop {
                        let ((), made) = Tracker::count(|| {
                            let mut turn = app.turn(bound).expect("shard turn");
                            let _ = turn.step();
                            turn.wait(bound, Duration::from_millis(1))
                                .expect("shard wait");
                        });
                        shard.allocations.fetch_add(made, Ordering::Relaxed);
                        if done.load(Ordering::Relaxed) {
                            break;
                        }
                    }
                })
                .expect("shard retirement");
            stop.fire().expect("shutdown");
        })
        .expect("shard driver retirement");
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    for event in report.into_events().expect("native ownership reports") {
        teardown.report(event);
    }
    teardown.verify().expect("shard receive retirement");
}

fn group<P: routing::Placement + Send, R>(
    place: P,
    setup: Setup,
    body: impl FnOnce(SocketAddr, &[Shard; 4]) -> R,
) -> Option<R> {
    let count = routing::Count::try_from(4).expect("four shards");
    let mut group = match routing::Group::bind(BIND, count, place) {
        Ok(group) => group,
        Err(datagram::Error::Unsupported { .. }) => return None,
        Err(error) => panic!("routing group: {error:?}"),
    };
    let shards: [Shard; 4] = Default::default();
    let done = AtomicBool::new(false);
    let mut address = None;
    let output = thread::scope(|scope| {
        for (binding, shard) in group.split().zip(&shards) {
            use routing::Socket as _;
            address = Some(binding.local_addr());
            let (identity, _) = peer::raw(SEED).expect("server identity");
            let tls = identity.server().expect("server TLS");
            let done = &done;
            scope.spawn(move || serve(binding, tls, setup, shard, done));
        }
        let output = body(address.expect("bound group"), &shards);
        done.store(true, Ordering::Relaxed);
        output
    });
    Some(output)
}

fn socket() -> UdpSocket {
    let socket = UdpSocket::bind(BIND).expect("client socket");
    socket
        .set_read_timeout(Some(QUIET))
        .expect("client receive bound");
    socket
}

fn initial(dcid: &[u8], scid: &[u8], number: u64, token: &[u8]) -> Vec<u8> {
    peer::Initial::new(dcid, scid, number)
        .token(token)
        .seal(&[frame::TYPE_PING])
        .expect("authenticated Initial")
}

fn receive(socket: &UdpSocket) -> Option<Vec<u8>> {
    let mut buffer = [0; 2048];
    for _ in 0..20 {
        match socket.recv(&mut buffer) {
            Ok(len) => return Some(buffer[..len].to_vec()),
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) => {}
            Err(error) => panic!("client receive: {error:?}"),
        }
    }
    None
}

#[track_caller]
fn silent(socket: &UdpSocket) {
    let mut buffer = [0; 2048];
    match socket.recv(&mut buffer) {
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
            ) => {}
        other => panic!("unexpected response: {other:?}"),
    }
}

struct Redirect {
    wire: Vec<u8>,
    scid: Vec<u8>,
    token: Vec<u8>,
}

#[track_caller]
fn redirect(socket: &UdpSocket, original: &[u8], scid: &[u8]) -> Redirect {
    let wire = receive(socket).expect("Retry response");
    let packet = retry::Ref::decode(&wire).expect("Retry packet");
    let mut scratch = Vec::new();
    let verified = packet
        .verify_into(
            cid::Ref::new(original).expect("original CID"),
            cid::Ref::new(scid).expect("client CID"),
            &mut scratch,
        )
        .expect("Retry integrity")
        .expect("bound Retry");
    let issued = verified.scid().into_slice().to_vec();
    let token = verified.token().to_vec();
    assert_eq!(issued.len(), routing::CONNECTION_ID_LEN);
    assert!(wire.len() < 1200 / 3);
    Redirect {
        wire,
        scid: issued,
        token,
    }
}

#[track_caller]
fn ask(server: SocketAddr, socket: &UdpSocket, original: &[u8], scid: &[u8]) -> Redirect {
    socket
        .send_to(&initial(original, scid, 0, &[]), server)
        .expect("first Initial");
    redirect(socket, original, scid)
}

#[track_caller]
fn accepted(server: SocketAddr, socket: &UdpSocket, scid: &[u8], redirect: &Redirect) {
    socket
        .send_to(&initial(&redirect.scid, scid, 1, &redirect.token), server)
        .expect("second Initial");
    let wire = receive(socket).expect("server Initial");
    assert!(retry::Ref::decode(&wire).is_err(), "second Retry");
    assert_eq!(wire[0] & 0xf0, 0xc0);
    assert_eq!(usize::from(wire[5]), scid.len());
    let local = 6 + scid.len();
    assert_eq!(usize::from(wire[local]), routing::CONNECTION_ID_LEN);
    assert_eq!(wire[local + 1], redirect.scid[0]);
}

#[track_caller]
fn settled(shards: &[Shard; 4], expected: [usize; 4]) {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let actual = [0, 1, 2, 3].map(|index| shards[index].created.load(Ordering::Relaxed));
        if actual == expected {
            return;
        }
        assert!(Instant::now() < deadline, "{actual:?} != {expected:?}");
        thread::sleep(Duration::from_millis(5));
    }
}

fn token(
    secret: &[u8; 32],
    from: SocketAddr,
    expiry: u64,
    original: &[u8],
    issued: &[u8],
) -> Vec<u8> {
    let SocketAddr::V4(from) = from else {
        panic!("the spread fixture binds IPv4");
    };
    let mut encoded = [0; 27];
    encoded[0] = 4;
    encoded[1..5].copy_from_slice(&from.ip().octets());
    encoded[17..19].copy_from_slice(&from.port().to_be_bytes());
    let mut auth = b"qretrytok".to_vec();
    auth.extend_from_slice(&encoded);
    auth.extend_from_slice(&expiry.to_be_bytes());
    auth.push(original.len() as u8);
    auth.extend_from_slice(original);
    auth.push(issued.len() as u8);
    auth.extend_from_slice(issued);
    let signed = hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, secret), &auth);
    let mut token = expiry.to_be_bytes().to_vec();
    token.push(original.len() as u8);
    token.extend_from_slice(original);
    token.extend_from_slice(&signed.as_ref()[..16]);
    token
}

#[test]
fn redirects_in_turn() {
    let ran = group(routing::Spread::new(SECRET), PLAIN, |server, shards| {
        for warm in 0..4_u8 {
            let client = socket();
            ask(server, &client, &[0x30 + warm; 8], &[warm; 8]);
        }
        thread::sleep(QUIET);
        let before = shards[0].allocations.load(Ordering::Relaxed);
        let clients: Vec<_> = (0..8_u8)
            .map(|index| {
                let client = socket();
                let scid = [index; 8];
                let redirect = ask(server, &client, &[0x40 + index; 8], &scid);
                assert_eq!(redirect.scid[0], index % 4);
                (client, scid, redirect)
            })
            .collect();
        thread::sleep(QUIET);
        assert_eq!(shards[0].allocations.load(Ordering::Relaxed), before);
        settled(shards, [0; 4]);

        for (client, scid, redirect) in &clients {
            accepted(server, client, scid, redirect);
        }
        settled(shards, [2; 4]);
        assert!(shards[0].allocations.load(Ordering::Relaxed) > before);

        let scid = [0x21; 8];
        let original = [0x51; 8];
        let client = socket();
        let redirect = ask(server, &client, &original, &scid);
        let mut moved = redirect.scid.clone();
        moved[0] = (moved[0] + 1) % 4;
        client
            .send_to(&initial(&moved, &scid, 1, &redirect.token), server)
            .expect("moved Initial");
        silent(&client);
        let mut forged = redirect.token.clone();
        *forged.last_mut().expect("token tag") ^= 1;
        client
            .send_to(&initial(&redirect.scid, &scid, 1, &forged), server)
            .expect("forged Initial");
        silent(&client);
        let other = socket();
        other
            .send_to(&initial(&redirect.scid, &scid, 1, &redirect.token), server)
            .expect("replayed Initial");
        silent(&other);

        let from = client.local_addr().expect("client address");
        let now = civil::Source::read(&civil::System::NEW)
            .expect("token epoch")
            .floor_secs()
            .ticks();
        let chosen = [2, 9, 9, 9, 9, 9, 9, 9, 9];
        let stale = token(&SECRET, from, now - 1, &original, &chosen);
        client
            .send_to(&initial(&chosen, &scid, 1, &stale), server)
            .expect("expired Initial");
        silent(&client);
        let wrong = token(&[0x6c; 32], from, now + 5, &original, &chosen);
        client
            .send_to(&initial(&chosen, &scid, 1, &wrong), server)
            .expect("foreign Initial");
        silent(&client);
        settled(shards, [2; 4]);
        let fresh = Redirect {
            wire: Vec::new(),
            scid: chosen.to_vec(),
            token: token(&SECRET, from, now + 5, &original, &chosen),
        };
        accepted(server, &client, &scid, &fresh);
        settled(shards, [2, 2, 3, 2]);

        let mut early = vec![0; 1200];
        early[0] = 0xd3;
        early[1..5].copy_from_slice(&1_u32.to_be_bytes());
        early[5] = 8;
        early[6..14].fill(0x52);
        early[14] = 8;
        early[23] = 0x44;
        early[24] = 0x97;
        let client = socket();
        client.send_to(&early, server).expect("early data");
        silent(&client);
        client
            .send_to(&NEGOTIATION, server)
            .expect("unknown version");
        let wire = receive(&client).expect("Version Negotiation");
        assert_eq!(wire[0] & 0x80, 0x80);
        assert_eq!(wire[1..5], [0; 4]);
        settled(shards, [2, 2, 3, 2]);
    });
    assert!(ran.is_some() || cfg!(target_os = "macos"));
}

#[test]
fn repeats_split_hello() {
    let ran = group(routing::Spread::new(SECRET), PLAIN, |server, shards| {
        let scid = [0x61; 8];
        let original = [0x71; 8];
        let client = socket();
        client
            .send_to(&initial(&original, &scid, 0, &[]), server)
            .expect("first Initial");
        client
            .send_to(&initial(&original, &scid, 1, &[]), server)
            .expect("second Initial");
        let first = redirect(&client, &original, &scid);
        let second = redirect(&client, &original, &scid);
        assert_eq!(first.wire, second.wire);
        let next = ask(server, &socket(), &[0x72; 8], &[0x62; 8]);
        assert_eq!(next.scid[0], (first.scid[0] + 1) % 4);

        let crowd: Vec<_> = (0..36_u8)
            .map(|index| {
                let client = socket();
                client
                    .send_to(&initial(&[0x80 + index; 8], &[index; 8], 0, &[]), server)
                    .expect("concurrent Initial");
                client
            })
            .collect();
        let mut placed = [0; 4];
        for (index, client) in (0..36_u8).zip(&crowd) {
            let scid = [index; 8];
            let redirect = redirect(client, &[0x80 + index; 8], &scid);
            placed[usize::from(redirect.scid[0])] += 1;
            accepted(server, client, &scid, &redirect);
        }
        assert_eq!(placed, [9; 4]);
        settled(shards, [9; 4]);

        let flood = socket();
        for index in 0..512_u16 {
            let mut other = [0xc0; 8];
            other[..2].copy_from_slice(&index.to_be_bytes());
            ask(server, &flood, &other, &[0x63; 8]);
        }
        let evicted = ask(server, &client, &original, &scid);
        assert_ne!(evicted.scid, first.scid);
        accepted(server, &client, &scid, &evicted);
        let mut expected = [9; 4];
        expected[usize::from(evicted.scid[0])] += 1;
        settled(shards, expected);
    });
    assert!(ran.is_some() || cfg!(target_os = "macos"));
}

#[test]
fn direct_accepts_first() {
    let ran = group(routing::Direct, PLAIN, |server, shards| {
        for index in 0..6_u8 {
            let scid = [index; 8];
            let original = [0x90 + index; 8];
            let client = socket();
            client
                .send_to(&initial(&original, &scid, 0, &[]), server)
                .expect("first Initial");
            let wire = receive(&client).expect("server Initial");
            assert!(retry::Ref::decode(&wire).is_err(), "Retry without spread");
            assert_eq!(wire[6 + scid.len() + 1], 0);
        }
        settled(shards, [6, 0, 0, 0]);
        let scid = [0x64; 8];
        let client = socket();
        client
            .send_to(
                &initial(&[2, 8, 8, 8, 8, 8, 8, 8, 8], &scid, 0, &[]),
                server,
            )
            .expect("addressed Initial");
        let wire = receive(&client).expect("server Initial");
        assert!(retry::Ref::decode(&wire).is_err(), "Retry without spread");
        assert_eq!(wire[6 + scid.len() + 1], 2);
        settled(shards, [6, 0, 1, 0]);
    });
    assert!(ran.is_some() || cfg!(target_os = "macos"));
}

#[test]
fn redirects_when_full() {
    let ran = group(
        routing::Spread::new(SECRET),
        Setup { rows: 1, ..PLAIN },
        |server, shards| {
            let held: Vec<_> = (0..4_u8)
                .map(|index| {
                    let client = socket();
                    let scid = [index; 8];
                    let redirect = ask(server, &client, &[0xa0 + index; 8], &scid);
                    assert_eq!(redirect.scid[0], index);
                    accepted(server, &client, &scid, &redirect);
                    client
                })
                .collect();
            settled(shards, [1; 4]);
            let client = socket();
            let scid = [0x24; 8];
            let redirect = ask(server, &client, &[0xa4; 8], &scid);
            assert_eq!(redirect.scid[0], 0);
            client
                .send_to(&initial(&redirect.scid, &scid, 1, &redirect.token), server)
                .expect("second Initial");
            silent(&client);
            settled(shards, [1; 4]);
            drop(held);
        },
    );
    assert!(ran.is_some() || cfg!(target_os = "macos"));
}

#[test]
fn honors_address_tokens() {
    const ADDRESS: [u8; 32] = [0x7d; 32];
    let setup = Setup {
        address: Some(ADDRESS),
        ..PLAIN
    };
    let ran = group(routing::Spread::new(SECRET), setup, |server, shards| {
        let expiry = civil::Source::read(&civil::System::NEW)
            .expect("token epoch")
            .floor_secs()
            .ticks()
            + 60;
        let returned = |original: [u8; 8], scid: [u8; 8], flip: u8| {
            let client = socket();
            let from = client.local_addr().expect("client address");
            let mut token = peer::address_token(&ADDRESS, from, expiry, &original);
            token[31] ^= flip;
            client
                .send_to(&initial(&original, &scid, 0, &token), server)
                .expect("returning Initial");
            client
        };
        let scid = [0x31; 8];
        let client = returned([0xb0; 8], scid, 0);
        let wire = receive(&client).expect("server Initial");
        assert!(
            retry::Ref::decode(&wire).is_err(),
            "Retry on the validated home turn"
        );
        assert_eq!(wire[0] & 0xf0, 0xc0);
        assert_eq!(wire[6 + scid.len() + 1], 0);
        settled(shards, [1, 0, 0, 0]);

        let scid = [0x32; 8];
        let client = returned([0xb1; 8], scid, 0);
        let moved = redirect(&client, &[0xb1; 8], &scid);
        assert_eq!(moved.scid[0], 1);
        accepted(server, &client, &scid, &moved);
        settled(shards, [1, 1, 0, 0]);

        for index in 2..4_u8 {
            let redirect = ask(server, &socket(), &[0xb0 + index; 8], &[0x30 + index; 8]);
            assert_eq!(redirect.scid[0], index);
        }
        let scid = [0x35; 8];
        let client = returned([0xb4; 8], scid, 1);
        let forged = redirect(&client, &[0xb4; 8], &scid);
        assert_eq!(forged.scid[0], 0);
        settled(shards, [1, 1, 0, 0]);
    });
    assert!(ran.is_some() || cfg!(target_os = "macos"));
}

#[test]
fn honors_plain_tokens() {
    const ADDRESS: [u8; 32] = [0x7e; 32];
    let setup = Setup {
        address: Some(ADDRESS),
        ..PLAIN
    };
    let ran = group(routing::Spread::new(SECRET), setup, |server, shards| {
        let expiry = civil::Source::read(&civil::System::NEW)
            .expect("token epoch")
            .floor_secs()
            .ticks()
            + 60;
        let client = socket();
        let from = client.local_addr().expect("client address");
        let token = peer::address_token(&ADDRESS, from, expiry, &[]);
        assert_eq!(token.len(), 24);
        let scid = [0x41; 8];
        client
            .send_to(&initial(&[0xc0; 8], &scid, 0, &token), server)
            .expect("returning Initial");
        let wire = receive(&client).expect("server Initial");
        assert!(
            retry::Ref::decode(&wire).is_err(),
            "Retry for a valid predecessor token"
        );
        assert_eq!(wire[0] & 0xf0, 0xc0);
        assert_eq!(wire[6 + scid.len() + 1], 0);
        settled(shards, [1, 0, 0, 0]);
    });
    assert!(ran.is_some() || cfg!(target_os = "macos"));
}

#[test]
fn honors_pinned_shard() {
    let ran = group(routing::Spread::new(SECRET), PLAIN, |server, shards| {
        for entropy in [0xe0, 0xe1_u8] {
            let mut pinned = [entropy; routing::CONNECTION_ID_LEN];
            pinned[0] = 2;
            let scid = [entropy ^ 0x80; 8];
            let client = socket();
            let redirect = ask(server, &client, &pinned, &scid);
            assert_eq!(redirect.scid[0], 2, "a pinned client left its shard");
            accepted(server, &client, &scid, &redirect);
        }
        settled(shards, [0, 0, 2, 0]);
        let redirect = ask(server, &socket(), &[0xe8; 8], &[0x68; 8]);
        assert_eq!(redirect.scid[0], 0, "a pinned attempt consumed a turn");
    });
    assert!(ran.is_some() || cfg!(target_os = "macos"));
}

#[test]
fn refusals_keep_turn() {
    const ADDRESS: [u8; 32] = [0x7f; 32];
    let setup = Setup {
        address: Some(ADDRESS),
        ..PLAIN
    };
    let ran = group(routing::Spread::new(SECRET), setup, |server, shards| {
        let expiry = civil::Source::read(&civil::System::NEW)
            .expect("token epoch")
            .floor_secs()
            .ticks()
            + 60;
        let client = socket();
        let from = client.local_addr().expect("client address");
        let token = peer::address_token(&ADDRESS, from, expiry, &[0xd0; 8]);
        let mut damaged = initial(&[0xd0; 8], &[0x51; 8], 0, &token);
        let last = damaged.len() - 1;
        damaged[last] ^= 1;
        client.send_to(&damaged, server).expect("damaged Initial");
        silent(&client);
        settled(shards, [0; 4]);

        let scid = [0x52; 8];
        let fresh = socket();
        let redirect = ask(server, &fresh, &[0xd1; 8], &scid);
        assert_eq!(redirect.scid[0], 0, "a refused attempt consumed a turn");
        accepted(server, &fresh, &scid, &redirect);
        let redirect = ask(server, &socket(), &[0xd2; 8], &[0x53; 8]);
        assert_eq!(redirect.scid[0], 1);
        settled(shards, [1, 0, 0, 0]);
    });
    assert!(ran.is_some() || cfg!(target_os = "macos"));
}

fn early(dcid: &[u8], scid: &[u8]) -> Vec<u8> {
    let mut wire = vec![0xd3, 0, 0, 0, 1, dcid.len() as u8];
    wire.extend_from_slice(dcid);
    wire.push(scid.len() as u8);
    wire.extend_from_slice(scid);
    wire.push(32);
    wire.extend_from_slice(&[0x5a; 32]);
    wire
}

#[test]
fn admits_behind_early_data() {
    let ran = group(routing::Spread::new(SECRET), PLAIN, |server, shards| {
        let client = socket();
        let scid = [0x41; 8];
        let original = [0xd0; 8];
        let mut first = early(&original, &scid);
        first.extend_from_slice(&initial(&original, &scid, 0, &[]));
        client.send_to(&first, server).expect("first flight");
        let redirect = redirect(&client, &original, &scid);
        assert_eq!(redirect.scid[0], 0);
        let mut second = early(&redirect.scid, &scid);
        second.extend_from_slice(&initial(&redirect.scid, &scid, 1, &redirect.token));
        client.send_to(&second, server).expect("second flight");
        let wire = receive(&client).expect("server Initial");
        assert!(retry::Ref::decode(&wire).is_err(), "second Retry");
        assert_eq!(wire[0] & 0xf0, 0xc0);
        assert_eq!(wire[6 + scid.len() + 1], 0);
        settled(shards, [1, 0, 0, 0]);
    });
    assert!(ran.is_some() || cfg!(target_os = "macos"));
}

#[test]
fn handshakes_balance() {
    let ran = group(routing::Spread::new(SECRET), PLAIN, |server, shards| {
        let (_, key) = peer::raw(SEED).expect("server identity");
        let dial = client::Plan::<1>::new(
            BIND,
            Config {
                max_conns: 8,
                ..ENDPOINT
            },
        )
        .expect("client plan");
        let settings = Events::settings(32, dial.as_ref()).expect("client receive capacity");
        recovery::Teardown::new([Id::fixed::<1>()])
            .try_drive(settings, |core, stop, [d1], seeds| {
                let mut log = gso::Events::default();
                let client = dial
                    .bind::<_, owner::Owned>(&mut log, core.driver(), seeds.1, d1)
                    .expect("native client");
                let auth = tls::client(key).expect("client TLS authority");
                PROPAGATE
                    .run(core, client, TIMEOUT, |app| {
                        let bound: Bound<Span> = TIMEOUT.into();
                        let wait = Duration::from_millis(1);
                        once(app, bound, wait, |Step(mut client, step)| {
                            for index in 1..=8_u64 {
                                client
                                    .connect(
                                        step.now(),
                                        server,
                                        &auth,
                                        Options::default(),
                                        index.to_be_bytes().to_vec(),
                                    )
                                    .expect("client connection");
                            }
                        })
                        .expect("connect");
                        wait_for(app, bound, wait, |Step(client, _)| {
                            assert!(
                                client.handler().error.is_none(),
                                "{:?}",
                                client.handler().error
                            );
                            let served = [0, 1, 2, 3]
                                .map(|index| shards[index].established.load(Ordering::Relaxed));
                            assert!(served.iter().all(|&count| count <= 2), "{served:?}");
                            client.handler().established.len() == 8 && served == [2; 4]
                        })
                        .expect("handshakes");
                        recovery::Teardown::try_finish(app, stop)
                    })
                    .expect("client retirement")
                    .expect("client application");
            })
            .expect("client driver retirement");
    });
    assert!(ran.is_some() || cfg!(target_os = "macos"));
}
