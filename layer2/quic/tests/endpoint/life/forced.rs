use crate::common::{
    ClientRoot, peer,
    retry::{BIND, ENDPOINT, Events},
    routes,
    runtime::forced::{Observed, PAYLOAD},
    suite::{
        drive::{Step, once},
        peers::tls,
    },
};
use dope::core::{
    Errno,
    dope_sys::io::reactor::{complete::flags::Flow, event::Reclaimed},
    executor::{
        drive::{
            self,
            clock::{Bound, Span},
        },
        session::{self, PROPAGATE},
    },
};
use dope_quic::{
    proto::param,
    runtime::{
        endpoint::{client, server},
        receive,
    },
    stream::release::Cause,
};
use dope_test::{
    harness::{Executor, scenario::TIMEOUT},
    reclaim,
};
use std::time::Duration;

#[test]
fn free_payload() {
    let (signing, public) = peer::raw(0x37).expect("identity");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .initial_data(0)
        .local_bidi(0)
        .remote_bidi(0)
        .bidi_count(1)
        .try_build()
        .expect("zero stream credit");
    let server = server::Plan::<0, receive::Copied>::from_params(
        BIND,
        signing.server().expect("server TLS"),
        params.clone(),
        ENDPOINT,
    )
    .expect("server plan");
    let client = client::Plan::<1>::new(BIND, ENDPOINT).expect("client plan");
    let auth = tls::client(public).expect("client authority");
    let settings = Events::settings(64, (server.as_ref(), client.as_ref())).expect("driver claims");
    let mut teardown = reclaim::Events::default();
    Executor((), settings)
        .try_run(&mut teardown, |core, [d0, d1]: &mut [_; 2], seed| {
            let seeds = routes(seed);
            let mut srv = Observed::default();
            let mut cli = Observed::default();
            let driver = core.driver();
            let server = server.bind(&mut srv, driver, seeds.0, d0).expect("server");
            let client = client
                .bind::<_, crate::owner::Owned>(&mut cli, driver, seeds.1, d1)
                .expect("client");
            let remote = server.local_addr();
            let bound: Bound<Span> = TIMEOUT.into();
            let outcome =
                PROPAGATE.run(core, ClientRoot { server, client }, Duration::ZERO, |app| {
                    once(app, bound, Duration::ZERO, |Step(mut peers, step)| {
                        peers
                            .client
                            .connect(step.now(), remote, &auth, params, vec![0x37; 8])
                            .expect("connect");
                    })?;
                    loop {
                        app.turn(bound)?.wait(bound, Duration::ZERO)?;
                        let peers = app.inspect();
                        let server = peers.server.handler();
                        let client = peers.client.handler();
                        if server.is_drained() && client.is_drained() {
                            assert!(server.sent && client.sent, "both native send paths ran");
                            break Ok::<(), drive::Error>(());
                        }
                    }
                });
            assert!(srv.unexpected.is_none(), "{:?}", srv.unexpected);
            assert!(cli.unexpected.is_none(), "{:?}", cli.unexpected);
            assert!(
                matches!(
                    outcome,
                    Err(session::Error::Quiesce {
                        output: Ok(()),
                        drive: drive::Error::QuiescenceTimeout,
                        disarm: None,
                    })
                ),
                "forced quiescence must preserve the application result"
            );
            assert!(srv.closed && cli.closed);
            let (_, charge, cause) = srv.released.expect("one retained payload");
            assert!(matches!(cause, Cause::Closed));
            assert_eq!(charge.logical, PAYLOAD.len());
            assert_eq!(charge.owners, 1);
        })
        .expect("driver retirement");
    let mut receives = [None; 2];
    for event in teardown.0 {
        let Reclaimed::Recv { echo, result, flow } = event else {
            panic!("unexpected native retirement: {event:?}");
        };
        let slot = receives
            .iter_mut()
            .find(|slot| slot.is_none_or(|(found, _)| found == echo))
            .expect("only the two endpoint receive flights remain");
        let (_, ended) = slot.get_or_insert((echo, false));
        assert!(!*ended, "one terminal completion per native receive");
        assert!(
            result.is_ok() || matches!((result, flow), (Err(Errno::CANCELED), Flow::Last)),
            "unexpected receive completion: {result:?}, {flow:?}"
        );
        *ended = flow == Flow::Last;
    }
    assert!(
        receives
            .into_iter()
            .all(|entry| matches!(entry, Some((_, true)))),
        "both native receives reached their final completion"
    );
}
