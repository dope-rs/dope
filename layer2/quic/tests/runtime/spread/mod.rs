use crate::common::{
    peer, recovery,
    retry::{BIND, ENDPOINT, Events, initial, send_initial},
    runtime::{forced::Pending, gso, relay::NEGOTIATION},
    suite::{
        drive::{Step, once, wait_for},
        peers::tls,
    },
};
use dope::{
    core::{
        Backend,
        dope_sys::io::{reactor::event::Report as _, socket::route::Source as _},
        driver::route::Id,
        executor::{
            Build, Startup,
            drive::{
                self,
                clock::{Bound, Span},
            },
            session::PROPAGATE,
        },
        io::datagram,
    },
    runtime::{civil, process},
};
use dope_quic::{
    conn::{id, life::options::Options, scope::Access, wire::ingress::events},
    runtime::{
        endpoint::{client, config::Config, owner, server},
        mux::{
            Disposition,
            handler::{self, Change, Handler, Observe, SocketEvent, writable},
        },
        receive, routing,
    },
    stream::release,
    wire::packet::{cid, long::retry},
};
use dope_test::{
    alloc::Tracker,
    harness::{Executor, scenario::TIMEOUT, server::Pair},
    reclaim::Reports,
};
use o3::{buffer::hold::evidence, mem::raw::Storage};
use std::{
    fmt, io,
    net::{SocketAddr, SocketAddrV4, UdpSocket},
    pin::Pin,
    thread,
    time::{Duration, Instant},
};

mod hash;

const SECRET: [u8; 32] = [0x6b; 32];
const SEED: u8 = 0x47;
const QUIET: Duration = Duration::from_millis(100);
const LIFETIME: Duration = Duration::from_secs(30);

#[derive(Default)]
struct Shard {
    created: Vec<Instant>,
    closed: usize,
    established: usize,
    queued: usize,
    transferred: bool,
    warm: Option<usize>,
    retries: Option<usize>,
    opened: Option<usize>,
}

struct Count<'a, 'd>(&'a mut Shard, &'a mut Pending<'d, 0>);

impl<'d> Handler<'d, 0, Vec<u8>, id::Driver<'d>> for Count<'_, 'd> {
    type Connection = ();
    type Writable = writable::Off;
    const ESTABLISHED: bool = true;

    fn create<'scope>(
        self: Pin<&'scope mut Self>,
        _: Access<'scope, 'd, 0, Vec<u8>>,
        _: id::Handle<id::Driver<'d>, 0>,
    ) -> Result<(), handler::Rejected> {
        self.get_mut().0.created.push(Instant::now());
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
            self.get_mut().0.established += 1;
        }
        Disposition::Accept
    }

    fn close(self: Pin<&mut Self>, _: handler::Close, (): (), _: id::Handle<id::Driver<'d>, 0>) {
        self.get_mut().0.closed += 1;
    }

    fn observer(
        self: Pin<&mut Self>,
        interest: handler::Interest,
    ) -> Option<impl for<'event> Observe<SocketEvent<'event, id::Driver<'d>, 0>>> {
        matches!(
            interest,
            handler::Interest::Queued | handler::Interest::Flight | handler::Interest::Socket
        )
        .then_some(self)
    }
}

impl<'d> Observe<SocketEvent<'_, id::Driver<'d>, 0>> for Pin<&mut Count<'_, 'd>> {
    fn observe(self, event: SocketEvent<'_, id::Driver<'d>, 0>) {
        let Count(shard, pending) = self.get_mut();
        match event {
            SocketEvent::Accepted(..) => shard.queued += 1,
            SocketEvent::Transferred(..) => shard.transferred = true,
            SocketEvent::Settled(..) => {}
            _ => return,
        }
        pending.observe(&event);
    }
}

impl<'d> release::Sink<id::Handle<id::Driver<'d>, 0>> for Pin<&mut Count<'_, 'd>> {
    type Mode = evidence::Off;
}

impl<'d> events::Sink<id::Handle<id::Driver<'d>, 0>, &SocketAddr> for Pin<&mut Count<'_, 'd>> {}

#[derive(Clone, Copy)]
enum Tokens {
    Off,
    Address([u8; 32]),
    Retry,
}

#[derive(Clone, Copy)]
struct Setup {
    rows: usize,
    tokens: Tokens,
}

const PLAIN: Setup = Setup {
    rows: 64,
    tokens: Tokens::Off,
};

#[derive(Debug)]
struct Lost;

fn serve<'g, const FAIL: bool, P: routing::Placement + 'g, E: routing::Strategy + 'g>(
    binding: routing::Binding<'g, P, E>,
    setup: Setup,
    shard: &'g mut Shard,
    source: impl Build<Shutdown: Startup<Error: fmt::Debug> + 'g> + 'g,
) -> Result<(), Lost> {
    let (identity, _) = peer::raw(SEED).expect("server identity");
    let tls = identity.server().expect("server TLS");
    let mut options = Options::default();
    options.security.validation = match setup.tokens {
        Tokens::Off => None,
        Tokens::Address(secret) => Some(peer::validation(secret, false)),
        Tokens::Retry => Some(peer::validation(SECRET, true)),
    };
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
    shard.created.reserve_exact(setup.rows);
    let mut report = Reports::new(settings, [Id::fixed::<0>()]);
    let outcome = Executor(source, settings)
        .try_run(&mut report, |core, domains, seed| {
            use crate::common::routes;
            let mut pending = Pending::new(2 * ENDPOINT.outgoing_capacity);
            let endpoint = plan
                .bind(
                    Count(shard, &mut pending),
                    core.driver(),
                    routes(seed).0,
                    domains,
                )
                .expect("shard endpoint");
            let mut allocs = 0;
            let mut warm = None;
            let mut retries = None;
            let mut opened = None;
            let result = PROPAGATE
                .run(core, endpoint, LIFETIME, |app| {
                    let bound: Bound<Span> = LIFETIME.into();
                    loop {
                        let (result, made) = Tracker::count(|| {
                            let mut turn = app.turn(bound).expect("shard turn");
                            let _ = turn.step();
                            turn.wait(bound, Duration::from_millis(1))
                        });
                        allocs += made;
                        let endpoint = app.inspect();
                        let events = &*endpoint.handler().0;
                        if FAIL && events.transferred {
                            result.expect("worker still running");
                            let handle = endpoint.sole().expect("one opening connection");
                            let (_, _, view) = endpoint.inspect(handle).expect("live owner");
                            let journals = &view.output().recovery.packet_journals;
                            assert!(journals.count(dope_quic::conn::Epoch::Initial) > 0);
                            break Err(Lost);
                        }
                        match (events.queued, events.created.len()) {
                            (4, 0) => warm = Some(allocs),
                            (12, 0) => retries = Some(allocs),
                            (_, 2) => opened = Some(allocs),
                            _ => {}
                        }
                        match result {
                            Err(drive::Error::Shutdown) => break Ok(()),
                            result => result.expect("shard wait"),
                        }
                    }
                })
                .expect("shard retirement");
            assert!(pending.is_empty(), "native send retirement");
            shard.warm = warm;
            shard.retries = retries;
            shard.opened = opened;
            result
        })
        .expect("shard driver retirement");
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    for event in report.into_events().expect("native ownership reports") {
        teardown.report(event);
    }
    teardown.verify().expect("shard receive retirement");
    assert_eq!(
        shard.closed,
        shard.created.len(),
        "private connections retired"
    );
    outcome
}

enum Binding<'g> {
    Spread(routing::Binding<'g, routing::Spread, routing::Classic>),
    Direct(routing::Binding<'g, routing::Direct, routing::Classic>),
    HashSpread(routing::Binding<'g>),
    HashDirect(routing::Binding<'g, routing::Direct>),
}

type Checkpoints = Vec<(Instant, [usize; 4])>;

fn installed<'g>(
    mut bindings: impl Iterator<Item = Binding<'g>>,
    setup: Setup,
    shards: &mut [Shard],
    body: impl FnOnce(),
) {
    let Some((shard, rest)) = shards.split_first_mut() else {
        return body();
    };
    let binding = bindings.next().expect("shard binding");
    Pair::bind()
        .expect("worker harness")
        .run_unbound(
            move |source| match binding {
                Binding::Spread(binding) => serve::<false, _, _>(binding, setup, shard, source),
                Binding::Direct(binding) => serve::<false, _, _>(binding, setup, shard, source),
                Binding::HashSpread(binding) => serve::<false, _, _>(binding, setup, shard, source),
                Binding::HashDirect(binding) => serve::<false, _, _>(binding, setup, shard, source),
            },
            |_| installed(bindings, setup, rest, body),
        )
        .expect("worker lifecycle");
}

fn routed<P: routing::Placement>(place: P) -> Option<routing::Group<P, routing::Classic>> {
    use datagram::Steering as _;
    use routing::Steering as _;
    let count = routing::Count::try_from(4).expect("four shards");
    match routing::Group::bind_lb(BIND, count, (place, routing::Classic)) {
        Ok(group) => Some(group),
        Err(datagram::Error::Unsupported { address, plan }) => {
            let (_, _, steering) = (routing::Direct, routing::Classic).setup::<false>(count);
            assert_eq!(address, BIND);
            assert_eq!(Some(plan), steering.selection().1);
            let mut storage = Backend::STORAGE;
            assert_eq!(Backend::try_prepare(&mut storage, plan).err(), Some(plan));
            None
        }
        Err(error) => panic!("routing group: {error:?}"),
    }
}

fn group<'g>(
    bindings: impl Iterator<Item = Binding<'g>>,
    setup: Setup,
    body: impl FnOnce(SocketAddr, &mut Checkpoints),
) -> [Shard; 4] {
    use routing::Socket as _;
    let mut bindings = bindings.peekable();
    let address = match bindings.peek().expect("bound group") {
        Binding::Spread(binding) => binding.local_addr(),
        Binding::Direct(binding) => binding.local_addr(),
        Binding::HashSpread(binding) => binding.local_addr(),
        Binding::HashDirect(binding) => binding.local_addr(),
    };
    let mut shards: [Shard; 4] = Default::default();
    let mut marks = Vec::new();
    installed(bindings, setup, &mut shards, || {
        body(address, &mut marks);
    });
    if let Some(&(_, expected)) = marks.last() {
        assert_eq!(shards.each_ref().map(|shard| shard.created.len()), expected);
    }
    for (at, expected) in marks {
        let actual = shards
            .each_ref()
            .map(|shard| shard.created.partition_point(|&when| when <= at));
        assert_eq!(actual, expected);
    }
    shards
}

fn spread(setup: Setup, body: impl FnOnce(SocketAddr, &mut Checkpoints)) -> Option<[Shard; 4]> {
    let workers = routed(routing::Spread::new(SECRET))?;
    let mut sockets = Storage::new(());
    Some(group(
        workers.bindings(sockets.clear()).map(Binding::Spread),
        setup,
        body,
    ))
}

fn socket() -> UdpSocket {
    let socket = UdpSocket::bind(BIND).expect("client socket");
    socket
        .set_read_timeout(Some(QUIET))
        .expect("client receive bound");
    socket
}

fn token_epoch() -> u64 {
    civil::Source::read(&civil::System::NEW)
        .expect("token epoch")
        .floor_secs()
        .ticks()
}

fn address(client: &UdpSocket) -> SocketAddrV4 {
    let SocketAddr::V4(from) = client.local_addr().expect("client address") else {
        panic!("the token fixtures bind IPv4");
    };
    from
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

type Classic = Redirect<{ routing::CONNECTION_ID_LEN }>;

struct Redirect<const N: usize> {
    wire: Vec<u8>,
    scid: [u8; N],
    token: Vec<u8>,
}

impl<const N: usize> Redirect<N> {
    #[track_caller]
    fn read(socket: &UdpSocket, original: &[u8], scid: &[u8]) -> Self {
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
        let issued = verified
            .scid()
            .into_slice()
            .try_into()
            .expect("Retry CID width");
        let token = verified.token().to_vec();
        assert!(wire.len() < 1200 / 3);
        Self {
            wire,
            scid: issued,
            token,
        }
    }

    #[track_caller]
    fn ask(server: SocketAddr, socket: &UdpSocket, original: &[u8], scid: &[u8]) -> Self {
        send_initial(socket, server, original, scid, 0, &[]).expect("send Initial");
        Self::read(socket, original, scid)
    }

    #[track_caller]
    fn accept(&self, server: SocketAddr, socket: &UdpSocket, scid: &[u8]) {
        send_initial(socket, server, &self.scid, scid, 1, &self.token).expect("send Initial");
        placed(socket, scid, &self.scid[..N - routing::ENTROPY_LEN]);
    }
}

#[track_caller]
fn placed(socket: &UdpSocket, scid: &[u8], prefix: &[u8]) {
    let wire = receive(socket).expect("server Initial");
    assert!(retry::Ref::decode(&wire).is_err(), "unexpected Retry");
    assert_eq!(wire[0] & 0xf0, 0xc0);
    assert_eq!(usize::from(wire[5]), scid.len());
    let local = 6 + scid.len();
    assert_eq!(&wire[6..local], scid);
    assert_eq!(
        usize::from(wire[local]),
        routing::ENTROPY_LEN + prefix.len()
    );
    assert_eq!(&wire[local + 1..][..prefix.len()], prefix);
}

fn settled(marks: &mut Checkpoints, expected: [usize; 4]) {
    marks.push((Instant::now(), expected));
}

#[test]
fn redirects_in_turn() {
    let Some(shards) = spread(PLAIN, |server, shards| {
        for warm in 0..4_u8 {
            let client = socket();
            Classic::ask(server, &client, &[0x30 + warm; 8], &[warm; 8]);
        }
        let clients: Vec<_> = (0..8_u8)
            .map(|index| {
                let client = socket();
                let scid = [index; 8];
                let redirect = Classic::ask(server, &client, &[0x40 + index; 8], &scid);
                assert_eq!(redirect.scid[0], index % 4);
                (client, scid, redirect)
            })
            .collect();
        settled(shards, [0; 4]);

        for (client, scid, redirect) in &clients {
            redirect.accept(server, client, scid);
        }
        settled(shards, [2; 4]);

        let scid = [0x21; 8];
        let original = [0x51; 8];
        let client = socket();
        let redirect = Classic::ask(server, &client, &original, &scid);
        let mut moved = redirect.scid;
        moved[0] = (moved[0] + 1) % 4;
        send_initial(&client, server, &moved, &scid, 1, &redirect.token).expect("send Initial");
        silent(&client);
        let mut forged = redirect.token.clone();
        *forged.last_mut().expect("token tag") ^= 1;
        send_initial(&client, server, &redirect.scid, &scid, 1, &forged).expect("send Initial");
        silent(&client);
        let other = socket();
        send_initial(&other, server, &redirect.scid, &scid, 1, &redirect.token)
            .expect("send Initial");
        silent(&other);

        let from = address(&client);
        let now = token_epoch();
        let chosen = [2, 9, 9, 9, 9, 9, 9, 9, 9];
        for (secret, expiry) in [(&SECRET, now - 1), (&[0x6c; 32], now + 5)] {
            let token = peer::retry_token(secret, from, expiry, &original, &chosen);
            send_initial(&client, server, &chosen, &scid, 1, &token).expect("send Initial");
            silent(&client);
        }
        settled(shards, [2; 4]);
        let fresh = Classic {
            wire: Vec::new(),
            scid: chosen,
            token: peer::retry_token(&SECRET, from, now + 5, &original, &chosen),
        };
        fresh.accept(server, &client, &scid);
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
    }) else {
        return;
    };
    let issuing = &shards[0];
    let before = issuing.warm.expect("four warm-up replies");
    assert_eq!(issuing.retries, Some(before));
    assert!(issuing.opened.expect("two admissions") > before);
}

#[test]
fn repeats_split_hello() {
    spread(PLAIN, |server, shards| {
        let scid = [0x61; 8];
        let original = [0x71; 8];
        let client = socket();
        for number in [0, 1] {
            send_initial(&client, server, &original, &scid, number, &[]).expect("send Initial");
        }
        let first = Classic::read(&client, &original, &scid);
        let second = Classic::read(&client, &original, &scid);
        assert_eq!(first.wire, second.wire);
        let changed = Classic::ask(server, &client, &original, &[0x64; 8]);
        assert_eq!(changed.scid[0], (first.scid[0] + 1) % 4);
        let restored = Classic::ask(server, &client, &original, &scid);
        assert_eq!(restored.scid[0], (changed.scid[0] + 1) % 4);
        let other = Classic::ask(server, &socket(), &original, &scid);
        assert_eq!(other.scid[0], (restored.scid[0] + 1) % 4);

        let crowd: Vec<_> = (0..36_u8)
            .map(|index| {
                let client = socket();
                send_initial(&client, server, &[0x80 + index; 8], &[index; 8], 0, &[])
                    .expect("send Initial");
                client
            })
            .collect();
        let mut placed = [0; 4];
        for (index, client) in (0..36_u8).zip(&crowd) {
            let scid = [index; 8];
            let redirect = Classic::read(client, &[0x80 + index; 8], &scid);
            placed[usize::from(redirect.scid[0])] += 1;
            redirect.accept(server, client, &scid);
        }
        assert_eq!(placed, [9; 4]);
        settled(shards, [9; 4]);

        first.accept(server, &client, &scid);
        let mut expected = [9; 4];
        expected[usize::from(first.scid[0])] += 1;
        settled(shards, expected);
    });
}

#[test]
fn expires_retry_memo() {
    spread(PLAIN, |server, _| {
        let original = [0x72; 8];
        let scid = [0x62; 8];
        let client = socket();
        let first = Classic::ask(server, &client, &original, &scid);
        send_initial(&client, server, &original, &scid, 1, &[]).expect("send Initial");
        let repeat = Classic::read(&client, &original, &scid);
        assert_eq!(
            repeat.wire, first.wire,
            "inside the TTL the memo replays one turn"
        );
        thread::sleep(Duration::from_secs(11));
        send_initial(&client, server, &original, &scid, 2, &[]).expect("send Initial");
        let fresh = Classic::read(&client, &original, &scid);
        assert_ne!(
            fresh.wire, first.wire,
            "an expired memo must spend a new turn"
        );
        assert_eq!(fresh.scid[0], (first.scid[0] + 1) % 4);
        send_initial(&client, server, &original, &scid, 3, &[]).expect("send Initial");
        let again = Classic::read(&client, &original, &scid);
        assert_eq!(again.wire, fresh.wire, "the new attempt is memoized too");
    });
}

#[test]
fn direct_accepts_first() {
    let Some(workers) = routed(routing::Direct) else {
        return;
    };
    let mut sockets = Storage::new(());
    group(
        workers.bindings(sockets.clear()).map(Binding::Direct),
        PLAIN,
        |server, shards| {
            for index in 0..6_u8 {
                let scid = [index; 8];
                let original = [0x90 + index; 8];
                let client = socket();
                send_initial(&client, server, &original, &scid, 0, &[]).expect("send Initial");
                placed(&client, &scid, &[0]);
            }
            settled(shards, [6, 0, 0, 0]);
            addressed(server);
            settled(shards, [6, 1, 1, 1]);
        },
    );
}

fn addressed(server: SocketAddr) {
    for owner in 1..4 {
        let scid = [0x64; 8];
        let client = socket();
        let original = [owner, 8, 8, 8, 8, 8, 8, 8, 8];
        send_initial(&client, server, &original, &scid, 0, &[]).expect("send Initial");
        placed(&client, &scid, &[owner]);
    }
}

#[test]
fn worker_loss_with_flight() {
    use crate::common::suite::peers::{cid, packet};
    use dope_test::harness::scenario::run;
    use routing::Socket as _;
    let Some(workers) = routed(routing::Direct) else {
        return;
    };
    let mut sockets = Storage::new(());
    let mut bindings = workers.bindings(sockets.clear());
    let first = bindings.next().expect("first worker");
    let server = first.local_addr();
    let mut others: [Shard; 3] = Default::default();
    installed(bindings.map(Binding::Direct), PLAIN, &mut others, || {
        let mut lost = Shard::default();
        let outcome = Pair::bind().expect("worker harness").run_unbound(
            |source| serve::<true, _, _>(first, PLAIN, &mut lost, source),
            |_| {
                addressed(server);
                let (_, mut peer) = cid::server(SEED, &Options::default()).expect("ClientHello");
                let client = socket();
                client
                    .send_to(&peer.initial().expect("Initial"), server)
                    .expect("ClientHello");
                let mut wire = receive(&client).expect("first flight");
                let key =
                    packet::initial_key(&packet::CID, rustls::Side::Client).expect("Initial key");
                packet::server_initial(&mut wire, &key).expect("authenticated Initial");
            },
        );
        assert!(
            matches!(
                outcome,
                Err(run::Error::Server {
                    output: Err(Lost),
                    report: process::failure::bus::Report::Clean,
                })
            ),
            "{outcome:?}"
        );
        assert_eq!(lost.closed, 1);
    });
    assert_eq!(others.map(|shard| shard.closed), [1; 3]);
    assert_eq!(sockets.get().expect("external owner").local_addr(), server);
}

#[test]
fn redirects_when_full() {
    spread(Setup { rows: 1, ..PLAIN }, |server, shards| {
        let held: Vec<_> = (0..4_u8)
            .map(|index| {
                let client = socket();
                let scid = [index; 8];
                let redirect = Classic::ask(server, &client, &[0xa0 + index; 8], &scid);
                assert_eq!(redirect.scid[0], index);
                redirect.accept(server, &client, &scid);
                client
            })
            .collect();
        settled(shards, [1; 4]);
        let client = socket();
        let scid = [0x24; 8];
        let redirect = Classic::ask(server, &client, &[0xa4; 8], &scid);
        assert_eq!(redirect.scid[0], 0);
        send_initial(&client, server, &redirect.scid, &scid, 1, &redirect.token)
            .expect("send Initial");
        silent(&client);
        settled(shards, [1; 4]);
        drop(held);
    });
}

#[test]
fn honors_address_tokens() {
    const ADDRESS: [u8; 32] = [0x7d; 32];
    let setup = Setup {
        tokens: Tokens::Address(ADDRESS),
        ..PLAIN
    };
    spread(setup, |server, shards| {
        let expiry = token_epoch() + 60;
        let returned = |original: [u8; 8], scid: [u8; 8], flip: u8| {
            let client = socket();
            let from = address(&client);
            let mut token = peer::address_token(&ADDRESS, from, None, expiry, &original);
            token[31] ^= flip;
            send_initial(&client, server, &original, &scid, 0, &token).expect("send Initial");
            client
        };
        let scid = [0x31; 8];
        let client = returned([0xb0; 8], scid, 0);
        placed(&client, &scid, &[0]);
        settled(shards, [1, 0, 0, 0]);

        let scid = [0x32; 8];
        let client = returned([0xb1; 8], scid, 0);
        let moved = Classic::read(&client, &[0xb1; 8], &scid);
        assert_eq!(moved.scid[0], 1);
        moved.accept(server, &client, &scid);
        settled(shards, [1, 1, 0, 0]);

        for index in 2..4_u8 {
            let redirect = Classic::ask(server, &socket(), &[0xb0 + index; 8], &[0x30 + index; 8]);
            assert_eq!(redirect.scid[0], index);
        }
        let scid = [0x35; 8];
        let client = returned([0xb4; 8], scid, 1);
        let forged = Classic::read(&client, &[0xb4; 8], &scid);
        assert_eq!(forged.scid[0], 0);
        settled(shards, [1, 1, 0, 0]);
    });
}

#[test]
fn honors_plain_tokens() {
    const ADDRESS: [u8; 32] = [0x7e; 32];
    let setup = Setup {
        rows: 3,
        tokens: Tokens::Address(ADDRESS),
    };
    spread(setup, |server, shards| {
        let expiry = token_epoch() + 60;
        let mut pinned = [0; routing::CONNECTION_ID_LEN];
        for (index, nonce) in [(1, &[][..]), (2, &[]), (3, &[1; 8]), (4, &[2; 8])] {
            pinned[1] = index;
            let dcid = if index == 1 { &[0xc0; 8][..] } else { &pinned };
            let scid = [0x40 + index; 8];
            let client = socket();
            let token = peer::address_token(&ADDRESS, address(&client), None, expiry, nonce);
            assert_eq!(token.len(), 24 + nonce.len());
            send_initial(&client, server, dcid, &scid, 0, &token).expect("send Initial");
            if usize::from(index) > setup.rows {
                assert_eq!(Classic::read(&client, dcid, &scid).scid[0], 0);
            } else {
                placed(&client, &scid, &[0]);
                settled(shards, [usize::from(index), 0, 0, 0]);
            }
        }
        let next = Classic::ask(server, &socket(), &[0xc1; 8], &[0x45; 8]);
        assert_eq!(next.scid[0], 1, "pinned home consumed a turn");
    });
}

#[test]
fn honors_pinned_shard() {
    spread(PLAIN, |server, shards| {
        for entropy in [0xe0, 0xe1_u8] {
            let mut pinned = [entropy; routing::CONNECTION_ID_LEN];
            pinned[0] = 2;
            let scid = [entropy ^ 0x80; 8];
            let client = socket();
            let redirect = Classic::ask(server, &client, &pinned, &scid);
            assert_eq!(redirect.scid[0], 2, "a pinned client left its shard");
            redirect.accept(server, &client, &scid);
        }
        settled(shards, [0, 0, 2, 0]);
        let redirect = Classic::ask(server, &socket(), &[0xe8; 8], &[0x68; 8]);
        assert_eq!(redirect.scid[0], 0, "a pinned attempt consumed a turn");
    });
}

#[test]
fn refusals_keep_turn() {
    const ADDRESS: [u8; 32] = [0x7f; 32];
    let setup = Setup {
        tokens: Tokens::Address(ADDRESS),
        ..PLAIN
    };
    spread(setup, |server, shards| {
        let expiry = token_epoch() + 60;
        let client = socket();
        let from = address(&client);
        let token = peer::address_token(&ADDRESS, from, None, expiry, &[0xd0; 8]);
        let mut damaged = initial(&[0xd0; 8], &[0x51; 8], 0, &token).expect("original Initial");
        let last = damaged.len() - 1;
        damaged[last] ^= 1;
        client.send_to(&damaged, server).expect("damaged Initial");
        silent(&client);
        settled(shards, [0; 4]);

        let scid = [0x52; 8];
        let fresh = socket();
        let redirect = Classic::ask(server, &fresh, &[0xd1; 8], &scid);
        assert_eq!(redirect.scid[0], 0, "a refused attempt consumed a turn");
        redirect.accept(server, &fresh, &scid);
        let redirect = Classic::ask(server, &socket(), &[0xd2; 8], &[0x53; 8]);
        assert_eq!(redirect.scid[0], 1);
        settled(shards, [1, 0, 0, 0]);
    });
}

#[test]
fn admits_behind_early_data() {
    spread(PLAIN, |server, shards| {
        let client = socket();
        let scid = [0x41; 8];
        let original = [0xd0; 8];
        let mut first = peer::early(&original, &[0x42; 8]);
        first.extend_from_slice(&initial(&original, &scid, 0, &[]).expect("coalesced Initial"));
        client.send_to(&first, server).expect("first flight");
        let redirect = Classic::read(&client, &original, &scid);
        assert_eq!(redirect.scid[0], 0);
        let mut second = peer::early(&redirect.scid, &[0x43; 8]);
        second.extend_from_slice(
            &initial(&redirect.scid, &scid, 1, &redirect.token).expect("coalesced Initial"),
        );
        client.send_to(&second, server).expect("second flight");
        placed(&client, &scid, &[0]);
        settled(shards, [1, 0, 0, 0]);
    });
}

#[test]
fn handshakes_balance() {
    let Some(shards) = spread(PLAIN, |server, _| {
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
                            let ready = &client.handler().established;
                            ready.len() == 8
                                && ready.iter().all(|&handle| {
                                    let (_, _, view) =
                                        client.inspect(handle).expect("established client");
                                    view.output().lifecycle.handshake_confirmed
                                })
                        })
                        .expect("handshakes");
                        recovery::Teardown::try_finish(app, stop)
                    })
                    .expect("client retirement")
                    .expect("client application");
            })
            .expect("client driver retirement");
    }) else {
        return;
    };
    assert_eq!(shards.map(|shard| shard.established), [2; 4]);
}
