use std::{
    fmt::Debug,
    fs::File,
    io::{self, Write},
    mem::MaybeUninit,
    net::{Ipv4Addr, SocketAddr},
    process::ExitCode,
    time::Duration,
};

use dope::{
    core::{
        Backend, Errno,
        dope_sys::{
            io::fd::{Fd as _, Output},
            thread::Thread as _,
        },
        driver::settings::{self, claim::Needs},
        executor::{Build as _, drive::clock, session},
        io::datagram::payload::Len,
    },
    runtime::shutdown,
};
use dope_quic::{
    config::keys::Identity,
    conn::life::{options::Options, tls::clients::Authority},
    errors::SendFailure,
    proto::{cid, datagram::Arena, param},
    runtime::{
        endpoint::{client, config::Config, server},
        routing,
    },
};

mod peers;

const WIRE_BYTES: usize = 1200;
const TIMEOUT: Duration = Duration::from_secs(5);
const TOO_LARGE: &str = "input exceeds the DATAGRAM limit";

fn main() -> ExitCode {
    run().err().unwrap_or(ExitCode::SUCCESS)
}

/// Read one packet with one spare byte to detect input above the negotiated limit.
fn run() -> Result<(), ExitCode> {
    let max = Arena::payload_max(WIRE_BYTES, routing::CONNECTION_ID_LEN)
        .ok_or_else(|| fail("slot cannot fit a QUIC header and tag"))?;
    let arena = Arena::try_new(1, WIRE_BYTES + 1).map_err(fail)?;
    let mut packet = arena.try_acquire(max + 1).map_err(fail)?;
    let bytes = packet.payload_mut();
    let mut len = 0;
    loop {
        let count = Backend::read_stdin::<Errno>(&mut bytes[len..])
            .map_err(fail)?
            .len();
        if count == 0 {
            break;
        }
        len += count;
        if len > max {
            return Err(fail(TOO_LARGE));
        }
    }
    if len == 0 {
        return Ok(());
    }
    packet.truncate(len);

    let bind = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let seed = &mut MaybeUninit::uninit();
    let identity = Identity::from_seed(Backend::entropy(seed).map_err(fail)?).map_err(fail)?;
    let tls = Identity::client(identity.public_key()).map_err(fail)?;
    let auth = Authority::try_new((tls, Ipv4Addr::LOCALHOST)).map_err(fail)?;
    let params = param::Set::builder()
        .datagram(Some((max + 1) as u64))
        .try_build()
        .map_err(fail)?;
    let options = Options::try_from(params.clone()).map_err(fail)?;
    let config = Config {
        max_conns: 1,
        outgoing_capacity: 8,
        outgoing_bytes_capacity: 16_384,
        packet_buffer_slots: 8,
        packet_buffer_bytes: 2048,
        cid_rotation: cid::Rotation::disabled(),
        opening_lifetime: None,
    };
    let server =
        server::Plan::<0>::from_params(bind, identity.server().map_err(fail)?, params, config)
            .map_err(fail)?;
    let client = client::Plan::<1>::new(bind, config).map_err(fail)?;
    let settings = Needs::from_tree(&(server.as_ref(), client.as_ref()))
        .map_err(fail)?
        .apply_to(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(32_u32).map_err(fail)?,
            Len::fixed::<2048>(),
        )))
        .map_err(fail)?;
    let dcid = Backend::entropy::<{ routing::ENTROPY_LEN }>(&mut MaybeUninit::uninit())
        .map_err(fail)?
        .to_vec();
    let (source, stop) = shutdown::Pair::new().map_err(fail)?.split();
    let mut retired = peers::Retirement(Ok(()));
    let mut place = Default::default();
    let result = source
        .try_build(settings, &mut place)
        .map_err(|error| fail(error.kind()))?
        .run(
            (),
            packet,
            |packet, _loan, core, [srv, cli]: &mut [_; 2], seed| {
                let (routes, one) = seed.split().1.split();
                let (_, two) = routes.split();
                let server = server
                    .bind(peers::Peer::default(), core.driver(), one.rank::<0>(), srv)
                    .map_err(fail)?;
                let client = client
                    .bind(peers::Peer::default(), core.driver(), two.rank::<1>(), cli)
                    .map_err(fail)?;
                let remote = server.local_addr();
                session::PROPAGATE
                    .run(core, peers::Peers { server, client }, TIMEOUT, |app| {
                        let bound: clock::Bound<clock::Span> = TIMEOUT.into();
                        let handle = loop {
                            let mut turn = app.turn(bound).map_err(fail)?;
                            if let Some((mut peers, step)) = turn.step() {
                                let handle = peers
                                    .client
                                    .connect(step.now(), remote, &auth, options, dcid)
                                    .map_err(fail)?;
                                turn.finish().map_err(fail)?;
                                break handle;
                            }
                            turn.wait(bound, TIMEOUT).map_err(fail)?;
                        };
                        let mut pending = Some(packet);
                        loop {
                            let mut turn = app.turn(bound).map_err(fail)?;
                            if let Some((mut peers, step)) = turn.step() {
                                let client = peers.client.handler();
                                let server = peers.server.handler();
                                if let Some(error) = client.error.or(server.error) {
                                    return Err(error);
                                }
                                if client.ready
                                    && let Some(packet) = pending.take()
                                {
                                    match peers.client.try_pooled(step.now(), handle, packet) {
                                        Ok(()) => {}
                                        Err(SendFailure::Full(packet)) => pending = Some(packet),
                                        Err(SendFailure::Admission(_, cause)) => {
                                            return Err(fail(cause));
                                        }
                                        Err(SendFailure::Crypto(cause)) => return Err(fail(cause)),
                                        Err(SendFailure::Closed(_)) => {
                                            return Err(fail("connection closed"));
                                        }
                                        Err(SendFailure::Unsupported(_)) => {
                                            return Err(fail("DATAGRAM unsupported"));
                                        }
                                        Err(SendFailure::TooLarge(_)) => {
                                            return Err(fail(TOO_LARGE));
                                        }
                                    }
                                }
                                if server.received && arena.available() == 1 {
                                    turn.finish().map_err(fail)?;
                                    break;
                                }
                            }
                            turn.wait(bound, TIMEOUT).map_err(fail)?;
                        }
                        stop.fire().map_err(fail)?;
                        app.run(bound).map(drop).map_err(fail)
                    })
                    .map_err(fail)?
            },
            &mut retired,
        );
    result.map_err(|error| fail(error.cause()))??;
    retired.0
}

fn duplicate(output: Output) -> io::Result<File> {
    output
        .duplicate::<Backend, Errno>(3)
        .map(File::from)
        .map_err(|error| io::Error::from_raw_os_error(error.code().get()))
}

fn fail(cause: impl Debug) -> ExitCode {
    duplicate(Output::Stderr)
        .and_then(|mut file| writeln!(file, "{cause:?}"))
        .map_or(ExitCode::from(2), |()| ExitCode::FAILURE)
}
