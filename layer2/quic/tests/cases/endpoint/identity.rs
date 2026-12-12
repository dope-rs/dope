use crate::common::routes;
use crate::common::suite::drive::{Step, WAIT, wait_for};
use crate::common::{
    peer::{raw, udp},
    protocol, recovery,
    retry::{BIND, Events},
    suite::{mux::install::Counter, peers::packet},
};
use dope::core::driver::Local;
use dope::core::{
    Errno,
    dope_sys::io::reactor::{complete::flags::Flow, event::Reclaimed},
    driver::{
        route,
        settings::{self, claim::Needs},
    },
    executor::{
        drive::clock::{Bound, Span},
        session::PROPAGATE,
    },
    io::datagram::payload::Len,
};
use dope::runtime::shutdown;
use dope_quic::{
    conn::{
        id,
        life::options::{self, Options},
    },
    errors::Access,
    proto::param,
    runtime::{
        endpoint::{config::Config, server},
        receive,
    },
    wire::packet::{cid, long},
};
use dope_test::harness::Executor;
use dope_test::{
    harness::{peer::udp::Socket, scenario::TIMEOUT},
    reclaim::Reports,
};
use dope_tls::config::keys::Identity;
use std::{sync::Arc, time::Duration};

fn retired<'d>(driver: &mut Local<'d>) -> id::Handle<id::Driver<'d>, 0> {
    use crate::common::suite::peers::tls;
    use dope_quic::runtime::mux::builder;
    use std::pin::pin;

    let auth = tls::client([0x42; 32]).expect("client authority");
    let mut calls = Counter::<0>::default();
    let handle = {
        let now = driver.driver_ref().clock().now();
        let plan = builder::Plan::try_new(1, 4, 16 << 10).expect("router capacity");
        let owner = plan.bind(&mut calls, None, driver).expect("router");
        let peer = ([127, 0, 0, 1], 4433).into();
        pin!(owner)
            .connect(now, peer, &auth, Options::default(), &[0x41; 8])
            .expect("admitted connection")
    };
    assert_eq!(calls.closed, [handle]);
    handle
}

#[test]
fn drop_retires_router() {
    Executor((), settings::Config::default())
        .try_clean::<()>(|core, (), _| {
            retired(core.driver());
        })
        .expect("driver");
}

#[test]
fn alias_and_handle_owners() {
    let (identity, pin) = raw(0x7a).expect("identity");
    let client = Arc::new(Identity::client(pin).expect("client TLS"));
    let tls = identity.server().expect("TLS");
    let plans = [tls.clone(), tls].map(|cert| {
        server::Plan::<0, receive::Copied>::new(BIND, cert, Options::default(), protocol::INSTALL)
            .expect("server")
    });
    let settings = Needs::from_tree(plans[0].as_ref())
        .expect("claim")
        .apply_exact(Config::driver(settings::Datagram::fixed::<32, 2048>()))
        .expect("settings");
    let dcid = cid::Id::try_from([1, 1, 2, 3, 4, 5, 6, 7]).expect("destination CID");
    let scid = cid::Id::try_from([0x91; 8]).expect("source CID");
    let mut params = Vec::new();
    param::Set::default()
        .bind_client(&scid)
        .encode(&mut params)
        .expect("client parameters");
    let route = route::Id::fixed::<0>();
    let mut pending = plans.len();
    let mut prior = None;
    let mut stopped = false;
    for (index, plan) in plans.into_iter().enumerate() {
        let mut reports = Reports::new(settings, [route]);
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let shutdown = (index == 1).then_some(stop);
        Executor(source, settings)
            .try_run(&mut reports, |core, domains, seed| {
                let foreign = prior.map(|_| retired(core.driver()));
                let socket = Socket::bind(BIND).expect("peer socket");
                socket.nonblock(true);
                let mut peer =
                    packet::Session::try_parts(client.clone(), scid, dcid, params.clone())
                        .expect("client peer");
                let initial = peer.initial().expect("Initial");
                let mut buffer = [0; 2048];
                let mut events = Counter::default();
                let endpoint = plan
                    .bind(&mut events, core.driver(), routes(seed).0, domains)
                    .expect("install");
                let remote = endpoint.local_addr();
                let first = PROPAGATE
                    .run(core, endpoint, TIMEOUT, |app| {
                        let bound: Bound<Span> = TIMEOUT.into();
                        let mut first: Option<id::Handle<id::Driver<'_>, 0>> = None;
                        for row in 0..=usize::from(prior.is_some()) {
                            udp::send(&socket, remote, &initial).expect("send datagram");
                            let (handle, received) = loop {
                                let mut turn = app.turn(bound).expect("install");
                                if let Some((mut endpoint, step)) = turn.step()
                                    && let Some(handle) = endpoint.sole()
                                {
                                    let received = {
                                        let (_, _, view) =
                                            endpoint.inspect(handle).expect("installed");
                                        let mut cids = view.path().local.cids();
                                        assert_ne!(
                                            cids.next().expect("issued CID").1,
                                            dcid.as_slice()
                                        );
                                        assert!(cids.next().is_none());
                                        view.output().activity.amplification_received
                                    };
                                    assert_eq!(endpoint.handler().created, row + 1);
                                    if let Some((domain, position, epoch)) = prior
                                        && row == 0
                                    {
                                        assert_ne!(domain, handle.domain().identity());
                                        assert_eq!(position, handle.position());
                                        assert_eq!(epoch, handle.generation());
                                        let foreign = foreign.expect("foreign router");
                                        assert_eq!(foreign.position(), handle.position());
                                        assert_eq!(foreign.generation(), handle.generation());
                                        assert_ne!(foreign.domain(), handle.domain());
                                        assert_eq!(
                                            endpoint.connections(step.now()).try_close(foreign),
                                            Err(Access::InvalidHandle)
                                        );
                                        assert!(endpoint.handler().closed.is_empty());
                                    }
                                    turn.finish().expect("installed");
                                    break (handle, received);
                                }
                                turn.wait(bound, Duration::from_millis(10)).expect("wait");
                            };
                            if let Some(previous) = first {
                                assert_eq!(handle.index(), previous.index());
                                assert_eq!(handle.generation(), previous.generation() + 1);
                                break;
                            } else {
                                first = Some(handle);
                            }
                            if prior.is_some() {
                                udp::send(&socket, remote, &initial).expect("send datagram");
                            }
                            wait_for(app, bound, WAIT, |Step(mut endpoint, step)| {
                                let (_, _, view) = endpoint.inspect(handle).expect("live alias");
                                let output = view.output();
                                if prior.is_none()
                                    || output.activity.amplification_received
                                        >= received + initial.len() as u64
                                {
                                    if output.recovery.rtt.smoothed_rtt.is_some() {
                                        assert_eq!(endpoint.sole(), Some(handle));
                                        assert_eq!(endpoint.handler().created, row + 1);
                                        endpoint
                                            .connections(step.now())
                                            .try_close(handle)
                                            .expect("own handle");
                                        return true;
                                    }
                                    if let Some(wire) = udp::recv(&socket, remote, &mut buffer)
                                        .expect("receive datagram")
                                    {
                                        let _ = peer
                                            .receive(wire, &socket, remote, None)
                                            .expect("TLS flight");
                                    }
                                }
                                false
                            })
                            .expect("own close");
                            loop {
                                let mut turn = app.turn(bound).expect("retire");
                                if let Some((mut endpoint, step)) = turn.step()
                                    && endpoint.is_empty()
                                {
                                    assert_eq!(endpoint.handler().closed.last(), Some(&handle));
                                    assert_eq!(endpoint.handler().closed.len(), row + 1);
                                    assert!(endpoint.inspect(handle).is_none());
                                    endpoint.connections(step.now()).run(handle, |conn| {
                                        assert!(matches!(conn, Err(Access::InvalidHandle)))
                                    });
                                    if !turn.finish().expect("retired") && prior.is_none() {
                                        app.complete(bound).expect("first native completion");
                                    }
                                    break;
                                }
                                turn.wait(bound, Duration::from_millis(10)).expect("wait");
                            }
                        }
                        if let Some(stop) = shutdown {
                            stop.fire().expect("shutdown");
                            let _ = app.run(TIMEOUT).expect("application");
                        }
                        first.expect("first installation")
                    })
                    .expect("native retirement");
                assert!(events.received.is_none(), "{:?}", events.received);
                assert_eq!(events.certificates, 0);
                prior = Some((
                    first.domain().identity(),
                    first.position(),
                    first.generation(),
                ));
            })
            .expect("driver retirement");
        for event in reports.into_events().expect("native retirement") {
            let Reclaimed::RecvRoute {
                target,
                result,
                flow,
            } = event
            else {
                assert!(
                    !stopped && matches!(event, Reclaimed::Shutdown),
                    "{event:?}"
                );
                stopped = true;
                continue;
            };
            assert_eq!(target.route(), route.into());
            assert!(pending > 0, "receive after both sockets retired");
            if let Err(cause) = result {
                assert_eq!((cause, flow), (Errno::CANCELED, Flow::Last));
            }
            pending -= usize::from(flow == Flow::Last);
        }
        assert_eq!(pending, 1 - index);
    }
    assert_eq!(pending, 0, "one final receive per installed endpoint");
}

#[test]
fn shares_server_cid() {
    let (client, server, _) = protocol::configs::<0x7a, 8>().expect("TLS");
    let params = param::Set::default();
    let original = cid::Id::try_from([1, 1, 2, 3, 4, 5, 6, 7]).expect("original");
    let local = cid::Id::try_from(packet::CID).expect("source");
    let mut encoded = Vec::new();
    params
        .bind_client(&local)
        .encode(&mut encoded)
        .expect("parameters");
    let mut peer =
        packet::Session::try_parts(Arc::new(client), local, original, encoded).expect("peer");
    let mut config = options::Config::default();
    config.path.params = params;
    config.security.reset(Some([0x5c; 32]));
    let plan = server::Plan::<0, receive::Copied>::new(
        BIND,
        server,
        Options::try_from(config).expect("options"),
        protocol::INSTALL,
    )
    .expect("server");
    let settings =
        Events::layout::<true>(32, Len::fixed::<2048>(), plan.as_ref()).expect("settings");
    let socket = Socket::bind(BIND).expect("peer socket");
    socket.nonblock(true);
    recovery::Teardown::new([route::Id::fixed::<0>()])
        .try_drive(settings, |core, stop, [d0], seeds| {
            let mut events = Counter::default();
            let endpoint = plan
                .bind(&mut events, core.driver(), seeds.0, d0)
                .expect("install");
            let remote = endpoint.local_addr();
            PROPAGATE
                .run(core, endpoint, TIMEOUT, |app| {
                    let bound: Bound<Span> = TIMEOUT.into();
                    let mut issued = None;
                    let mut buffer = [0; 2048];
                    udp::send(&socket, remote, &peer.initial().expect("Initial"))
                        .expect("send datagram");
                    while peer.tls.is_handshaking() {
                        if let Some(wire) =
                            udp::recv(&socket, remote, &mut buffer).expect("receive datagram")
                        {
                            if let Ok(long::Parsed::Initial(header)) =
                                long::raw::Sequence::first(&mut &mut *wire)
                            {
                                let header = header.scid();
                                assert_ne!(header.as_slice(), original.as_slice());
                                if let Some(previous) = issued.replace(header) {
                                    assert_eq!(header.as_slice(), previous.as_slice());
                                }
                            }
                            let _ = peer
                                .receive(wire, &socket, remote, None)
                                .expect("TLS flight");
                        }
                        app.turn(bound)
                            .expect("handshake")
                            .wait(bound, Duration::from_millis(10))
                            .expect("wait");
                    }
                    let issued = issued.expect("server Initial");
                    let offer = param::Codec::decode(
                        peer.tls
                            .quic_transport_parameters()
                            .expect("peer parameters"),
                    )
                    .expect("parameters");
                    assert_eq!(
                        offer.identity().initial().map(|cid| cid.as_slice()),
                        Some(issued.as_slice())
                    );
                    udp::send(&socket, remote, &peer.finish(None).expect("Finished"))
                        .expect("send datagram");
                    loop {
                        let endpoint = app.inspect();
                        if let Some((_, _, view)) =
                            endpoint.sole().and_then(|key| endpoint.inspect(key))
                            && view.output().lifecycle.state.is_ready()
                        {
                            assert!(
                                view.path()
                                    .local
                                    .cids()
                                    .any(|(_, cid)| cid == issued.as_slice())
                            );
                            break;
                        }
                        app.turn(bound)
                            .expect("establish")
                            .wait(bound, Duration::from_millis(10))
                            .expect("wait");
                    }
                    recovery::Teardown::try_finish(app, stop)
                })
                .expect("native retirement")
                .expect("application");
            assert!(events.received.is_none(), "{:?}", events.received);
        })
        .expect("QUIC driver and receive retirement");
}
