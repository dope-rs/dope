use dope_core::executor::root::Runner as _;
use dope_core::{driver::schedule::clock::Deadline, executor::session::PROPAGATE};
use std::convert::Infallible;
pub mod common;
use dope_test::turn::Reach as _;

use std::{
    cell::Cell,
    net::{Ipv4Addr, Shutdown},
    rc::Rc,
    time::Duration,
};

use dope_core::driver::route::{Id, KeyTag};
use dope_manifold::network::wire::{
    self, Identity, failure,
    receive::{Policy, mode::Disabled},
};
use dope_manifold::{
    app::{env::Bundle, receive},
    client::{close::Reason, session::ingress},
    network::client::topology::plan,
    service::{Endpoint, Revision, Snapshot, bindings::failures, sync},
    timing::{Balanced, Throughput},
};
use dope_net::tcp::Tcp;
use dope_test::harness::{
    Executor, GUARD, peer,
    signals::{Gate, Progress as _},
};
use o3::{base::time::Positive, buffer::storage::Shared};

use crate::common::{
    contract::codec::{self, errors},
    manifold::{
        client::{
            Configure as _, Report,
            finish::{
                close::observe,
                half::{AFTER_EOF, Action, Half, Progress, RESPONSE},
            },
            switch::terminal::clean::Clean,
        },
        root::Until,
    },
    scenario::case::Connector,
};

#[test]
fn parser_error_redials() {
    run(codec::Outbound, Some(errors::Inbound), Reason::Protocol);
    run(
        codec::Pending::<1>,
        None::<Infallible>,
        Reason::Ingress(receive::Failure::ParseCapacity),
    );
}

fn run<C: observe::Input<E>, E: PartialEq>(codec: C, error: Option<E>, reason: Reason) {
    let listener = peer::TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("listener");
    let addr = listener.local_addr().expect("listener address");
    let plan = plan::Plan::<KeyTag<0>, 1, plan::Standard, plan::Local<C::Staging>>::new(
        1,
        plan::Spec::new(Duration::from_millis(10), Duration::from_secs(1))
            .expect("valid retry bounds"),
    )
    .expect("connector capacity");
    let config = plan.configured().expect("configure executor");
    Executor::audit(config, [Id::fixed::<0>()], |runtime, domains, seed| {
        let target = observe::Session::<C, E>::new(codec);
        let log = target.log.clone();
        let gate = log.gate.handle();
        let set = Snapshot::from_one(Revision::new(1), Endpoint::new(addr, addr));
        let host = plan
            .bind_local(Identity, runtime.driver(), common::route(seed), domains)
            .prepare::<_, _, _, sync::Preserve, _, Bundle<Tcp, Identity, Balanced>, 16>(
                ingress::Plan::none(),
                failures::Root,
                target,
                set,
                runtime.driver(),
            )
            .expect("create connector");
        PROPAGATE
            .run(runtime, host, Duration::from_secs(2), |app| {
                app.reach(&gate, 1);
                let first = listener.accept_in(Some(GUARD)).expect("connected peer");
                first.set_nodelay(true).expect("TCP_NODELAY");
                first.write_wait(Some(GUARD)).expect("write deadline");
                first.write_all(&[0xff]).expect("protocol-error byte");
                app.reach(&gate, 2);
                let live = log.events.take();
                let old = live.conn[0];
                let new = live.conn[1];
                assert_eq!(live.closed, [(old, reason)]);
                assert!(old.index() == new.index());
                assert_ne!(old, new);
                assert_eq!(live.replies, Some(0));
                log.events.set(live);
            })
            .expect("application teardown");
        log.audit.assert_idle();
        assert!(&*log.errors.values().expect("codec observations") == error.as_slice());
        log.finish();
    });
}

#[test]
fn retained_eof() {
    for action in [Action::Send, Action::Close] {
        half::<Identity>(action);
    }
    half::<Clean<true>>(Action::Timeout);
}

fn half<W>(action: Action)
where
    W: wire::Spec<OpenFailure = failure::Never, TerminalFailure = failure::Never> + 'static,
    W::Receive: Policy<W, Credit = Disabled>,
    for<'d> W::Runtime<'d, 'd, KeyTag<0>>: Default,
{
    let timeout = matches!(action, Action::Timeout);
    let send = matches!(action, Action::Send);
    let bytes = if timeout { b"x" } else { RESPONSE };
    peer::TcpScript::with(
        move |stream| {
            stream.write_all(bytes)?;
            if !timeout {
                stream.shutdown(Shutdown::Write)?;
            }
            peer::Peer::try_read_all(stream)
        },
        |peer| {
            let address = peer.addr();
            let conn = Gate::new();
            let parked = Gate::new();
            let release = Gate::new();
            let closed = Gate::new();
            let input = Rc::new(Cell::new(Vec::new()));
            let audit = Rc::new(Report::default());
            let handler = audit.case(Half {
                action,
                progress: Progress {
                    eof: false,
                    issued: false,
                    sent: false,
                    parked: parked.clone(),
                    release: release.clone(),
                },
                response: send.then(|| Shared::try_copy(AFTER_EOF).expect("EOF response")),
                conn: conn.clone(),
                closed: closed.clone(),
                input: input.clone(),
            });
            let lifetime = Positive::from_millis::<100>();
            let (config, layout, catalog) = if timeout {
                let retry = Duration::from_secs(1);
                Connector::<1>::new(address, retry, retry)
                    .lifetime(lifetime)
                    .prepare::<KeyTag<0>, Bundle<Tcp, W, Balanced>>()
            } else {
                Connector::<1>::new(address, Duration::from_millis(10), Duration::from_millis(50))
                    .prepare::<KeyTag<0>, Bundle<Tcp, W, Throughput>>()
            }
            .expect("client layout");
            Executor::audit(config, [Id::fixed::<0>()], |runtime, domains, seed| {
                let host = Connector::build::<KeyTag<0>, _, Bundle<Tcp, W, Throughput>>(
                    layout,
                    catalog,
                    handler,
                    runtime.driver(),
                    common::route(seed),
                    domains,
                )
                .expect("native preparation");
                let limit = Duration::from_secs(2);
                if timeout {
                    let now = runtime.driver().driver_ref().clock().now();
                    PROPAGATE.run(runtime, host, (now.into(), limit), |app| {
                        app.run_turns((Deadline::from(now), limit), Until(|| parked.hits() != 0))
                            .expect("hold plaintext before EOF");
                        assert_eq!(closed.hits(), 0);
                        app.run_turns(
                            (now.clamp_add(lifetime.get()), limit),
                            Until(|| closed.hits() == 1),
                        )
                        .expect("timeout retires held EOF");
                    })
                } else {
                    PROPAGATE.run(runtime, host, limit, |app| {
                        app.reach(&conn, 1);
                        app.reach(&parked, 2);
                        assert_eq!(closed.hits(), 0);
                        release.hit();
                        app.reach(&closed, 1);
                    })
                }
                .expect("application lifecycle")
            });
            assert_eq!([conn.hits(), closed.hits()], [1; 2]);
            assert_eq!(input.take(), bytes);
            assert!(matches!(audit.values(),
                Ok((faults, [Some(sent), Some(0)])) if faults.is_empty() && sent == usize::from(send)
            ));
            let got = peer.finish().expect("peer finish").expect("peer I/O");
            assert_eq!(got, if send { AFTER_EOF } else { b"" });
        },
    )
    .expect("spawn EOF peer");
}
