use crate::common::suite::peers::packet::receive_open;
use crate::common::{
    peer::udp,
    recovery::Teardown,
    retry::{BIND, ENDPOINT, Events},
    runtime::Error,
    suite::{
        mux::dispatch::ReplyEvents,
        peers::{cid, packet::Session},
    },
};
use dope::{
    core::{
        driver::{route::Id, schedule::clock::Deadline},
        executor::session,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{id, life::options::Options},
    runtime::{endpoint::server, receive},
};
use dope_test::harness::{
    peer::{self, Error::Syscall, udp::Socket},
    scenario::TIMEOUT,
};
use std::{io, net::SocketAddr, time::Duration};

pub struct Link<'d> {
    pub handle: id::Handle<id::Driver<'d>, 0>,
    pub deadline: Deadline<'d>,
    pub remote: SocketAddr,
    pub session: Session,
}

impl<'d> Link<'d> {
    pub fn send(&mut self, socket: &Socket<'_>, frames: &[u8]) -> Result<(), Error> {
        let packet = self.session.packet(frames).map_err(Error::Peer)?;
        udp::send(socket, self.remote, &packet).map_err(Error::Relay)
    }

    pub fn receive<'a>(
        &mut self,
        socket: &Socket<'_>,
        buffer: &'a mut [u8],
    ) -> Result<Option<Packet<'a>>, Error> {
        let Some(data) = udp::recv(socket, self.remote, buffer).map_err(Error::Socket)? else {
            return Ok(None);
        };
        let Some(opened) =
            receive_open(&mut self.session, data, socket, self.remote).map_err(Error::Peer)?
        else {
            return Ok(None);
        };
        let (number, wire, body) = opened.into_parts();
        Ok(Some(Packet {
            number: number.get(),
            len: wire.len(),
            cid: &wire[1..1 + self.session.local.as_slice().len()],
            body: &wire[body],
        }))
    }

    pub fn wait_pn(
        &mut self,
        app: &mut session::App<
            '_,
            '_,
            'd,
            crate::Host<'d, 0, ReplyEvents<'d>>,
            Teardown<1>,
            shutdown::Source,
        >,
        socket: &Socket<'_>,
        numbers: &mut Vec<u64>,
        buffer: &mut [u8],
    ) -> Result<(), Error> {
        while numbers.is_empty() {
            if let Some(packet) = self.receive(socket, buffer)? {
                numbers.push(packet.number);
            } else {
                cid::advance(app, self.deadline)?;
            }
        }
        Ok(())
    }

    pub(crate) fn run(
        options: Options,
        test: impl for<'a, 'env, 'run> FnOnce(
            &mut session::App<
                'a,
                'env,
                'run,
                crate::Host<'run, 0, ReplyEvents<'run>>,
                Teardown<1>,
                shutdown::Source,
            >,
            Link<'run>,
            &Socket<'_>,
            &Socket<'_>,
            Vec<u64>,
        ),
    ) -> Result<(), Error> {
        let (cert, mut peer) = cid::server(0x39, &options)?;
        let initial = peer.initial().map_err(Error::Peer)?;
        let plan = server::Plan::<0, receive::Copied>::new(BIND, cert, options, ENDPOINT)
            .map_err(Error::Plan)?;
        let settings = Events::settings(32, plan.as_ref()).map_err(Error::Claim)?;
        let active = Socket::bind(BIND).map_err(Error::Socket)?;
        let alt = bind_alt().map_err(Error::Socket)?;
        active.nonblock(true);
        alt.nonblock(true);
        let (source, stop) = shutdown::Pair::new().map_err(Error::Shutdown)?.split();
        let mut teardown = Teardown::new([Id::fixed::<0>()]);
        use crate::common::routes;
        use dope_test::harness::Executor;
        let native = Executor(source, settings).try_run(&mut teardown, |core, domains, seed| {
            let deadline = core
                .driver_ref()
                .clock()
                .now()
                .try_add(Duration::from_secs(2))
                .map_err(Error::Timer)?;
            let endpoint = plan
                .bind(
                    ReplyEvents::default(),
                    core.driver(),
                    routes(seed).0,
                    domains,
                )
                .map_err(Error::Bind)?;
            let remote = endpoint.local_addr();
            Ok(session::PROPAGATE.run(core, endpoint, TIMEOUT, |app| {
                let mut numbers =
                    cid::handshake(app, &mut peer, &active, remote, &initial, deadline)?;
                let handle =
                    cid::establish(app, &mut peer, &active, remote, deadline, &mut numbers)?;
                test(
                    app,
                    Link {
                        handle,
                        deadline,
                        remote,
                        session: peer,
                    },
                    &active,
                    &alt,
                    numbers,
                );
                Teardown::try_finish(app, stop)
            }))
        });
        crate::assert_session(native)?;
        teardown.verify().map_err(Error::Retire)
    }
}

pub struct Packet<'a> {
    pub number: u64,
    pub len: usize,
    pub cid: &'a [u8],
    pub body: &'a [u8],
}

pub(crate) fn token_frame(tag: u8, token: [u8; 8]) -> [u8; 9] {
    let mut bytes = [tag; 9];
    bytes[1..].copy_from_slice(&token);
    bytes
}

pub(crate) fn bind_alt<'a>() -> Result<Socket<'a>, peer::Error> {
    match Socket::bind(SocketAddr::from(([127, 0, 0, 2], 0))) {
        Err(Syscall(error))
            if io::Error::from_raw_os_error(error.code().get()).kind()
                == io::ErrorKind::AddrNotAvailable =>
        {
            Socket::bind(SocketAddr::from(([127, 0, 0, 9], 0)))
        }
        bound => bound,
    }
}
