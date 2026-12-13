use crate::common::poll::Probe as _;
use dope_fiber::session::Drive;
use dope_test::turn::Reach as _;
use std::{pin::Pin, rc::Rc, time::Duration};

use dope::{
    core::{
        driver::{
            route::{App as _, Id, KeyTag, table::conn::Capacity},
            settings::errors::Claim,
        },
        executor::{drive, session::PROPAGATE},
        io::fd::outbound,
    },
    manifold::{
        app::creation::Error,
        client::conn,
        network::wire::{Identity, Spec, domain::Local, failure},
    },
    net::tcp::Tcp,
};
use dope_fiber::net::{Io, client::Plan};
use dope_fiber::task::Task;
use dope_test::{
    harness::{
        Executor,
        peer::{self, AcceptScript},
        scenario,
    },
    turn,
};

pub mod common;
use common::First;
use common::network::rounds::{
    CopyTo as _,
    client::{
        Exchange, Runtime as _,
        gated::{Probe, Wire},
    },
};

fn try_ping<'d, W>(
    app: &mut impl Drive<'d>,
    mut io: Io<'_, 'd, 'd, W, conn::Id<'d, KeyTag<0>>>,
) -> Result<Result<Vec<u8>, Exchange<'d, W>>, drive::Error>
where
    W: Spec<TerminalFailure = failure::Never> + 'd,
{
    if let Err(error) = app.drive((), io.write_all(b"ping"))? {
        return Ok(Err(Exchange::Write(error)));
    }
    let mut got = Vec::new();
    loop {
        match app.drive((), io.read())? {
            Ok(Some(mut lease)) => {
                if let Err(error) = lease.try_copy_to(&mut got, usize::MAX) {
                    return Ok(Err(Exchange::Consume(error)));
                }
            }
            Ok(None) => break,
            Err(error) => return Ok(Err(Exchange::Read(error))),
        }
    }
    Ok(Ok(got))
}

#[test]
fn route_claims() {
    const CONNECTIONS: usize = 1025;

    let port = Plan::<Tcp, Identity>::new(Capacity::fixed::<CONNECTIONS>(), Identity);
    let config = port.try_config().expect("outbound configuration");
    assert_eq!(config.file_slots().accept().count().get(), 0);
    assert_eq!(config.file_slots().outbound().count().get(), CONNECTIONS);

    let first = Plan::<Tcp, Identity>::new(Capacity::fixed::<1>(), Identity);
    let second = Plan::<Tcp, Identity>::new(Capacity::fixed::<1>(), Identity);
    assert!(matches!((&first, &second).try_config(),
        Err(Claim::DuplicateRoute(id)) if id == KeyTag::<0>::ID
    ));
}

#[test]
fn reuses_cancelled_slot() {
    let plan = Plan::<Tcp, Identity>::new(Capacity::fixed::<1>(), Identity);
    let setup = plan.try_config().expect("client config");
    Executor::audit(setup, [Id::fixed::<0>()], |core, _: &mut (), seed| {
        let port = plan.try_build(core.driver().storage()).expect("port");
        let _slot =
            outbound::Reserved::<KeyTag<0>>::try_new(core.driver(), Capacity::fixed::<1>().into())
                .expect("outbound slot");
        assert!(matches!(
            port.machine(core.driver(), First::key(seed)),
            Err(Error::Descriptor(outbound::Error::Occupied))
        ));
    });

    let reply: &[u8] = b"PONG-after-cancel";
    AcceptScript::with(
        |peer| -> Result<(), peer::Error> {
            for _ in 0..2 {
                let stream = peer.accept()?;
                stream.read_wait(Some(Duration::from_secs(2)))?;
                let mut req = [0u8; 64];
                if matches!(stream.read(&mut req), Ok(n) if n > 0) {
                    return stream.write_all(reply);
                }
            }
            Ok(())
        },
        |server| {
            let addr = server.addr();
            Executor::audit(setup, [Id::fixed::<0>()], |core, _: &mut (), seed| {
                let port = plan.try_build(core.driver().storage()).expect("port");
                let link = port
                    .machine(core.driver(), First::key(seed))
                    .expect("machine");
                PROPAGATE
                    .run(core, link, scenario::TIMEOUT, |app| {
                        let output = app.drive((), turn::TEST.poll_once(port.connect(addr)))?;
                        assert!(output.is_none());
                        let io = app
                            .drive((), port.connect(addr))?
                            .ok()
                            .expect("replacement");
                        let bytes = try_ping(app, io)?.ok().expect("ping roundtrip");
                        assert_eq!(bytes, reply);
                        Ok::<_, drive::Error>(())
                    })
                    .expect("client teardown")
                    .expect("progress");
                server.finish().expect("peer completion").expect("peer io");
            });
        },
    )
    .expect("reply server");
}

#[test]
fn reuses_settled_slot() {
    const RESPONSE: &[u8] = b"PONG-after-settled-cancel";

    AcceptScript::with(
        |peer| -> Result<(), peer::Error> {
            let old = peer.accept()?;
            old.read_wait(Some(Duration::from_secs(2)))?;
            old.write_all(b"H")?;
            let mut byte = [0; 1];
            assert_eq!(
                old.read(&mut byte)?,
                0,
                "settled cancellation must actively close the unclaimed socket"
            );

            let new = peer.accept()?;
            new.write_all(b"H")?;
            let mut req = [0; 4];
            new.read_exact(&mut req)?;
            assert_eq!(&req, b"ping");
            new.write_all(RESPONSE)
        },
        |server| {
            let addr = server.addr();

            let probe = Rc::new(Probe::default());
            let plan = Plan::<Tcp, Wire>::new(Capacity::fixed::<1>(), ());
            let setup = plan.try_config().expect("client config");
            Executor::audit(setup, [Id::fixed::<0>()], |core, _: &mut (), seed| {
                let port = plan.try_build(core.driver().storage()).expect("port");
                let link = port
                    .machine_in(
                        Local::new(Rc::clone(&probe)),
                        core.driver(),
                        First::key(seed),
                    )
                    .expect("machine");
                PROPAGATE
                    .run(core, link, scenario::TIMEOUT, |app| {
                        {
                            let mut old = Task::new(port.connect(addr));
                            let first = app.drive((), turn::TEST.poll_once(Pin::new(&mut old)))?;
                            assert!(first.is_none(), "connect must own a pending ticket");
                            app.reach(&probe.established, 1);
                        }
                        app.reach(&probe.retired, 1);
                        let next = app
                            .drive((), port.connect(addr))?
                            .ok()
                            .expect("replacement");
                        app.reach(&probe.established, 2);
                        let bytes = try_ping(app, next)?.ok().expect("ping roundtrip");
                        assert_eq!(bytes, RESPONSE);
                        Ok::<_, drive::Error>(())
                    })
                    .expect("client teardown")
                    .expect("progress");
                server.finish().expect("peer completion").expect("peer io");
            });
        },
    )
    .expect("the settled-cancel reply-server thread must start");
}
