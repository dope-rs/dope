use crate::common::{
    peer::{self, udp},
    recovery::Teardown,
    runtime::Error,
    suite::{
        mux::dispatch::ReplyEvents,
        peers::packet::{self, Session, bytes},
    },
};
use dope::{
    core::{
        control,
        driver::schedule::clock::{Deadline, Moment},
        executor::session::App,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{
        Epoch, id,
        life::options::{self, Options},
    },
    proto::param,
    runtime::{endpoint::Endpoint, mux::handler::Handler},
};
use dope_test::harness::peer::udp::Socket;
use dope_tls::config::keys::Identity;
use std::{net::SocketAddr, time::Duration};

pub(crate) fn server(
    seed: u8,
    options: &Options,
) -> Result<(rustls::ServerConfig, Session), Error> {
    let (identity, key) = peer::raw(seed).map_err(Error::Identity)?;
    let client = Identity::client(key).map_err(Error::Tls)?;
    let server = identity.server().map_err(Error::Tls)?;
    let peer = Session::try_new(client, options.params()).map_err(Error::Peer)?;
    Ok((server, peer))
}

pub(crate) fn path_options(limit: u64) -> Result<Options, Error> {
    let mut config = options::Config::default();
    config.path.params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(65_535))
        .cid_limit(limit)
        .initial_data(65_535)
        .stream_uni(65_535)
        .uni_count(1)
        .try_build()
        .map_err(Error::Parameters)?;
    config.security.reset(Some([0x51; 32]));
    Options::try_from(config).map_err(Error::Options)
}

pub(crate) fn stream_options() -> Result<Options, Error> {
    let mut config = options::Config::default();
    config.path.params = param::Set::builder()
        .initial_data(4096)
        .stream_uni(2048)
        .uni_count(3)
        .try_build()
        .map_err(Error::Parameters)?;
    config.streams.receive_segments = 1;
    config.streams.local_uni = 3;
    Options::try_from(config).map_err(Error::Options)
}

fn check<'d>(deadline: Deadline<'d>, now: Moment<'d>) -> Result<(), Error> {
    if deadline.is_due(now) {
        Err(Error::Deadline(deadline.into_raw()))
    } else {
        Ok(())
    }
}

pub(crate) fn advance<'d, D: control::raw::Project<'d>>(
    app: &mut App<'_, '_, 'd, D, Teardown<1>, shutdown::Source>,
    deadline: Deadline<'d>,
) -> Result<(), Error> {
    let mut turn = app.turn(()).map_err(Error::Drive)?;
    if let Some((_, step)) = turn.step() {
        check(deadline, step.now())?;
    }
    turn.wait((), Duration::from_millis(10))
        .map_err(Error::Drive)
}

pub(crate) fn receive_number(
    peer: &mut Session,
    socket: &Socket<'_>,
    remote: SocketAddr,
    packet: &mut [u8],
) -> Result<Option<u64>, packet::Error> {
    let Some(wire) = peer.receive(packet, socket, remote, None)? else {
        return Ok(None);
    };
    Ok(Some(peer.open(wire)?.number().get()))
}

pub(crate) fn handshake<'d, D: control::raw::Project<'d>>(
    app: &mut App<'_, '_, 'd, D, Teardown<1>, shutdown::Source>,
    peer: &mut Session,
    socket: &Socket<'_>,
    remote: SocketAddr,
    initial: &[u8],
    deadline: Deadline<'d>,
) -> Result<Vec<u64>, Error> {
    udp::send(socket, remote, initial).map_err(Error::Relay)?;
    let mut received = Vec::new();
    let mut buffer = [0; 2048];
    loop {
        if let Some(packet) = udp::recv(socket, remote, &mut buffer).map_err(Error::Socket)? {
            received.extend(receive_number(peer, socket, remote, packet).map_err(Error::Peer)?);
            match peer.finish(None) {
                Err(packet::Error::NotDone) => {}
                Err(error) => return Err(Error::Peer(error)),
                Ok(finished) => {
                    let mut turn = app.turn(()).map_err(Error::Drive)?;
                    if let Some((_, step)) = turn.step() {
                        check(deadline, step.now())?;
                    }
                    let _ = turn.finish().map_err(Error::Drive)?;
                    udp::send(socket, remote, &finished).map_err(Error::Relay)?;
                    return Ok(received);
                }
            }
        }
        advance(app, deadline)?;
    }
}

pub(crate) fn establish<'d>(
    app: &mut App<'_, '_, 'd, Endpoint<'d, 0, ReplyEvents<'d>>, Teardown<1>, shutdown::Source>,
    peer: &mut Session,
    socket: &Socket<'_>,
    remote: SocketAddr,
    deadline: Deadline<'d>,
    received: &mut Vec<u64>,
) -> Result<id::Handle<id::Driver<'d>, 0>, Error> {
    let mut buffer = [0; 2048];
    loop {
        for _ in 0..32 {
            let Some(packet) = udp::recv(socket, remote, &mut buffer).map_err(Error::Socket)?
            else {
                break;
            };
            received.extend(receive_number(peer, socket, remote, packet).map_err(Error::Peer)?);
        }
        let mut turn = app.turn(()).map_err(Error::Drive)?;
        if let Some((end, step)) = turn.step() {
            check(deadline, step.now())?;
            assert!(
                end.handler().errors.is_empty(),
                "{:?}",
                end.handler().errors
            );
            if let Some(handle) = end.handler().ready {
                let _ = turn.finish().map_err(Error::Drive)?;
                return Ok(handle);
            }
        }
        turn.wait((), Duration::from_millis(10))
            .map_err(Error::Drive)?;
    }
}

pub(crate) fn settle<'d, H>(
    app: &mut App<'_, '_, 'd, Endpoint<'d, 0, H>, Teardown<1>, shutdown::Source>,
    peer: &mut Session,
    socket: &Socket<'_>,
    remote: SocketAddr,
    deadline: Deadline<'d>,
    handle: id::Handle<id::Driver<'d>, 0>,
    received: Vec<u64>,
) -> Result<Option<u64>, Error>
where
    H: Handler<'d, 0, Vec<u8>, id::Driver<'d>>,
    Endpoint<'d, 0, H>: control::raw::Project<'d>,
{
    let mut frames = Vec::new();
    let mut latest = None;
    for number in received {
        latest = latest.max(Some(number));
        bytes::push_ack(&mut frames, number).map_err(|e| Error::Peer(packet::Error::VarInt(e)))?;
    }
    if !frames.is_empty() {
        let wire = peer.packet(&frames).map_err(Error::Peer)?;
        udp::send(socket, remote, &wire).map_err(Error::Relay)?;
    }
    let mut buffer = [0; 2048];
    loop {
        for _ in 0..32 {
            let Some(packet) = udp::recv(socket, remote, &mut buffer).map_err(Error::Socket)?
            else {
                break;
            };
            if let Some(number) =
                receive_number(peer, socket, remote, packet).map_err(Error::Peer)?
            {
                latest = latest.max(Some(number));
                let ack = bytes::ack(number).map_err(|e| Error::Peer(packet::Error::VarInt(e)))?;
                let wire = peer.packet(&ack).map_err(Error::Peer)?;
                udp::send(socket, remote, &wire).map_err(Error::Relay)?;
            }
        }
        let end = app.inspect();
        let (_, _, view) = end.inspect(handle).ok_or(Error::Connection)?;
        let journals = &view.output().recovery.packet_journals;
        if latest.is_some()
            && [Epoch::Initial, Epoch::Handshake, Epoch::Application]
                .into_iter()
                .all(|epoch| journals.count(epoch) == 0)
        {
            return Ok(latest);
        }
        advance(app, deadline)?;
    }
}
