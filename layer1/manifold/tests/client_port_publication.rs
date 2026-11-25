pub mod common;

use std::{ mem, num::NonZero, ops::ControlFlow, rc::Rc, time::Duration};

use dope_core::driver::{
    route::{Id, KeyTag, table::conn::Capacity},
    settings,
};
use dope_manifold::{
    app::{Host, env::Bundle},
    client::{
        attempt,
        close::{Directive, Reason},
        conn::engine,
        deadline,
        port::Port,
    },
    timing::Throughput,
};
use dope_net::{Transport as _, tcp};
use dope_manifold::network::connection::egress;
use dope_manifold::network::connection::egress::metadata::arena::Store;
use dope_net::tcp::Tcp;
use dope_manifold::network::wire::domain::Local;
use dope_runtime::executor::session::Completion;
use dope_test::{
    fibers,
    harness::{GUARD, peer::TcpAcceptor, signals::Gate},
    reclaim::Reports,
};
use o3::{
    buffer::{pool, storage},
    depot::capacity,
    mem::quota,
};

use crate::common::{
    contract::Report,
    manifold::{
        client::connect::ports::{App, NESTED, PAYLOAD, pair},
        wire::Negotiated,
    },
    scenario::case::attempt::Attempts,
};

#[test]
fn publication_keeps_owner() {
    let peer = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind peer");
    let config = settings::Config::for_profile::<Throughput>();

    let mut finish = Completion::new();
    let mut reports = Reports::<_>::new(config, [Id::fixed::<0>()]);
    let audit = Rc::new(Report::default());

    dope_test::scope::Driver::new(config).try_run(
        Attempts::<KeyTag<0>>::new(capacity::Count::new(1)),
        dope_test::scope::Run::new(|storage, mut session| {
            let source = storage.pinned().get_ref();
            let attempt =
                source
                    .try_reserve()
                    .expect("attempt slot")
                    .start(attempt::StreamTarget::new(
                        peer.local_addr().expect("peer address"),
                        Tcp::options(tcp::StreamConfig::default()),
                    ));
            let stores = (0..5)
                .map(|_| {
                    Store::try_new(
                        dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<2, 32>()),
                        NonZero::<usize>::MIN,
                    )
                    .expect("port store")
                })
                .collect::<Vec<_>>();
            let ports = stores
                .into_iter()
                .map(|store| Port::try_new(store, &session.driver().regions().0).expect("port"))
                .collect();
            let done = Gate::new();
            let app = App::new(
                ports,
                done.clone(),
                Rc::clone(&audit),
                |ports, conn, work, _, token| {
                    let buffers = pool::Pool::try_new(2, 8).expect("payload pool");
                    for (case, port) in ports.iter().enumerate() {
                        assert!(matches!(port.pending(conn), Some(egress::Pending::Absent)));
                        if case == 3 {
                            assert!(port.finish_write(conn).is_ok(), "port shutdown");
                            assert!(matches!(port.pending(conn), Some(egress::Pending::Present)));
                            let cleared = match port.retire(conn, work, token) {
                                ControlFlow::Break(cleared) => cleared,
                                ControlFlow::Continue(mut drain) => {
                                    assert!(matches!(drain.take(), quota::Admission::Empty));
                                    drain.finish()
                                }
                            };
                            assert!(matches!(cleared, egress::Cleared::Done));
                            assert!(port.pending(conn).is_none());
                            continue;
                        }
                        let body = storage::Shared::try_copy(PAYLOAD).expect("body");
                        let address = body.as_ref().as_ptr();
                        let payload = pair(&buffers, body);
                        'publication: {
                            let hold = port.try_reserve(token, conn, payload, ()).ok().expect("reservation");
                            if case == 4 {
                                assert!(port.finish_write(conn).is_ok());
                                let payload = hold.validate().err().expect("write sealed");
                                let (_, body) = payload.into_parts();
                                assert_eq!(body.as_ref().as_ptr(), address);
                                break 'publication;
                            }
                            let validated = hold.validate().ok().expect("validated generation");
                            if case == 2 {
                                mem::forget(validated);
                            } else {
                                let mut publishing = validated.begin();
                                assert!(matches!(
                                    port.retire(conn, work, publishing.token()),
                                    ControlFlow::Break(egress::Cleared::Retry),
                                ));
                                let nested = pair(
                                    &buffers,
                                    storage::Shared::try_copy(NESTED).expect("nested body"),
                                );
                                let rejected = port.try_reserve(publishing.token(), conn, nested, ())
                                    .err().expect("publication excludes nested admission");
                                assert!(matches!(rejected.error(), dope_manifold::client::port::write::Error::Inactive));
                                drop(rejected);
                                if case == 0 {
                                    publishing.publish();
                                } else {
                                    let (_, body) = publishing.into_inner().into_parts();
                                    assert_eq!(body.as_ref().as_ptr(), address);
                                }
                            }
                        }
                        let mut cancels = 0;
                        let cleared = match port.retire(conn, work, token) {
                            ControlFlow::Break(cleared) => cleared,
                            ControlFlow::Continue(mut drain) => {
                                while let quota::Admission::Item(payload) = drain.take() {
                                    cancels += 1;
                                    let (_, body) = payload.into_inner().into_parts();
                                    assert_eq!(body.as_ref().as_ptr(), address);
                                }
                                drain.finish()
                            }
                        };
                        assert!(matches!(cleared, egress::Cleared::Done));
                        assert_eq!(cancels, usize::from(case == 0));
                        assert!(!port.is_active(conn));
                        assert!(matches!(
                            port.retire(conn, work, token),
                            ControlFlow::Break(egress::Cleared::Done),
                        ));
                        assert_eq!(cancels, usize::from(case == 0));
                    }
                    None
                },
            );
            let result = {
                let engine =
                    engine::Machine::<_, _, _, Bundle<Tcp, Negotiated, Throughput>>::try_new(
                        app,
                        source,
                        Capacity::fixed::<1>(),
                        dope_net::link::egress::Config::default(),
                        Local::new(()),
                        &mut session.driver(),
                    )
                    .expect("connector construction");

                session.with_quiesce(
                    &mut finish,
                    Host::new(engine),
                    Duration::from_secs(2),
                    |mut running| {
                        let wait = fibers::TEST.try_wait(&mut running, &done, 1);
                        let faults = audit.faults.values().expect("port observations");
                        assert!(faults.is_empty(), "{faults:?}");
                        assert_eq!(wait.expect("publication progress"), fibers::Wait::Reached);
                    },
                )
            };
            assert!(matches!(result, Ok(())), "engine lifecycle");
            attempt.cancel();
        }),
        |event| reports.push(event),
        |result| match result {
            Ok(output) => output,
            Err(dope_test::scope::Error::Create(cause)) => {
                Err(cause.kind()).expect("native creation")
            }
            Err(dope_test::scope::Error::Close(cause)) => {
                Err(cause.cause().map_storage(|rejected| &rejected.cause))
                    .expect("native storage and retirement")
            }
        },
    );
    assert!(
        matches!(reports.events(), Ok(events) if events.is_empty()),
        "unexpected reclaim: {reports:?}"
    );
    let faults = audit.faults.values().expect("port observations");
    assert!(faults.is_empty(), "{faults:?}");
    assert_eq!(
        (audit.sent.get(), audit.cancelled.get()),
        (Some(0), Some(0))
    );
    let stream = peer
        .accept_for(GUARD)
        .expect("accept peer")
        .expect("connected peer");
    stream.read_wait(Some(GUARD)).expect("peer read deadline");
    assert_eq!(stream.read(&mut [0]).expect("peer teardown"), 0);
}

#[test]
fn deadline_cuts_retiring_queue() {
    for (queued_close, retired, incoming) in [
        (false, false, false),
        (true, false, false),
        (false, false, true),
        (false, true, false),
    ] {
        let peer = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("peer");
        let config = settings::Config::for_profile::<Throughput>();

        let mut finish = Completion::new();
        let audit = Rc::new(Report::default());

        dope_test::scope::Driver::new(config).try_run(
            Attempts::<KeyTag<0>>::new(capacity::Count::new(1)),
            dope_test::scope::Run::new(|storage, mut session| {
                let source = storage.pinned().get_ref();
                let attempt =
                    source
                        .try_reserve()
                        .expect("attempt")
                        .start(attempt::StreamTarget::new(
                            peer.local_addr().expect("address"),
                            Tcp::options(tcp::StreamConfig::default()),
                        ));
                let store = Store::try_new(
                    dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<1, 32>()),
                    NonZero::<usize>::MIN,
                )
                .expect("port storage");
                let port = Port::try_new(store, &session.driver().regions().0).expect("port");
                let app = App::new(
                    vec![port],
                    Gate::new(),
                    Rc::clone(&audit),
                    |ports, conn, work, queue, token| {
                        let buffers = pool::Pool::try_new(1, 8).expect("payload pool");
                        let body = storage::Shared::try_copy(PAYLOAD).expect("body");
                        let payload = pair(&buffers, body);
                        assert!(matches!(
                            queue.try_enqueue(token, payload),
                            Ok(())
                        ));
                        let retire = Directive::reconnect(Reason::EndpointRetired);
                        if queued_close {
                            assert!(ports[0].finish_write(conn).is_ok());
                            ports[0].close(conn, retire);
                        }
                        if retired {
                            let cleared = match ports[0].retire(conn, work, token) {
                                ControlFlow::Break(cleared) => cleared,
                                ControlFlow::Continue(mut drain) => {
                                    while let quota::Admission::Item(value) = drain.take() {
                                        drop(value);
                                    }
                                    drain.finish()
                                }
                            };
                            assert!(matches!(cleared, egress::Cleared::Done));
                        }
                        if !incoming {
                            ports[0].close(
                                conn,
                                Directive::cut_retry(Reason::Timeout(deadline::Kind::Inbound)),
                            );
                        }
                        if queued_close {
                            assert!(ports[0].finish_write(conn).is_ok());
                            None
                        } else {
                            Some(retire)
                        }
                    },
                );
                let done = app.done.clone();
                let closed = app.closed.clone();
                let reason = Rc::clone(&app.reason);
                let result = {
                    let engine =
                        engine::Machine::<_, _, _, Bundle<Tcp, Negotiated, Throughput>>::try_new(
                            app,
                            source,
                            Capacity::fixed::<1>(),
                            dope_net::link::egress::Config::default(),
                            Local::new(()),
                            &mut session.driver(),
                        )
                        .expect("connector construction");

                    session.with_quiesce(
                        &mut finish,
                        Host::new(engine),
                        Duration::from_secs(2),
                        |mut running| {
                            let stream = if incoming {
                                assert_eq!(
                                    fibers::TEST
                                        .try_wait(&mut running, &done, 1)
                                        .expect("queued output"),
                                    fibers::Wait::Reached,
                                );
                                let stream =
                                    peer.accept_for(GUARD).expect("accept").expect("connected");
                                stream.write(&[1]).expect("receive activation");
                                Some(stream)
                            } else {
                                None
                            };
                            assert_eq!(
                                fibers::TEST
                                    .try_wait(&mut running, &closed, 1)
                                    .expect("immediate retirement"),
                                fibers::Wait::Reached,
                            );
                            assert_eq!(reason.get(), Some(Reason::EndpointRetired));
                            let stream = stream.unwrap_or_else(|| {
                                peer.accept_for(GUARD).expect("accept").expect("connected")
                            });
                            stream.read_wait(Some(GUARD)).expect("peer deadline");
                            assert_eq!(stream.read(&mut [0]).expect("peer closed"), 0);
                        },
                    )
                };
                assert!(matches!(result, Ok(())), "engine lifecycle");
                attempt.cancel();
            }),
            |_| panic!("unexpected native reclaim"),
            |result| match result {
                Ok(output) => output,
                Err(dope_test::scope::Error::Create(cause)) => {
                    Err(cause.kind()).expect("native creation")
                }
                Err(dope_test::scope::Error::Close(cause)) => {
                    Err(cause.cause().map_storage(|rejected| &rejected.cause))
                        .expect("native storage and retirement")
                }
            },
        );
        assert!(audit.faults.values().expect("faults").is_empty());
        assert_eq!(
            (audit.sent.get(), audit.cancelled.get()),
            (Some(0), Some(1))
        );
    }
}

#[test]
fn terminal_batch_retires_entry_before_remaining_input() {
    use crate::common::manifold::client::{connect::batch, switch::terminal::queued};

    let peer = TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("peer");
    let config = settings::Config::for_profile::<Throughput>()
        .with_receive(settings::Receive::fixed::<2, 4096>());

    let mut finish = Completion::new();
    let mut reports = Reports::<_>::new(config, [Id::fixed::<0>()]);
    let audit = Rc::new(Report::default());
    let dropped = Gate::new();
    let dispatched = Gate::new();
    let mut stream = None;

    dope_test::scope::Driver::new(config).try_run(
        Attempts::<KeyTag<0>>::new(capacity::Count::new(1)),
        dope_test::scope::Run::new(|storage, mut session| {
            let source = storage.pinned().get_ref();
            let attempt = source
                .try_reserve()
                .expect("attempt")
                .start(attempt::StreamTarget::new(
                    peer.local_addr().expect("address"),
                    Tcp::options(tcp::StreamConfig::default()),
                ));
            let store = Store::try_new(
                dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<1, 32>()),
                NonZero::<usize>::MIN,
            )
            .expect("port storage");
            let port = Port::try_new(store, &session.driver().regions().0).expect("port");
            let app = App::<_, batch::Wire>::new(
                vec![port],
                Gate::new(),
                audit.clone(),
                |_, _, _, _, _| None,
            );
            let connected = app.done.clone();
            let closed = app.closed.clone();
            let wire = batch::State {
                closed: closed.clone(),
                dropped: dropped.clone(),
            };
            let result = {
                let engine =
                    engine::Machine::<_, _, _, Bundle<Tcp, batch::Wire, Throughput>>::try_new(
                        app,
                        source,
                        Capacity::fixed::<1>(),
                        dope_net::link::egress::Config::default(),
                        Local::new(wire),
                        &mut session.driver(),
                    )
                    .expect("connector construction");

                session.with_quiesce(
                    &mut finish,
                    Host::new(queued::Host {
                        inner: engine,
                        state: None,
                        renewal: None,
                        batch: Some(batch::Capture::new(dispatched.clone())),
                        pending: None,
                    }),
                    Duration::from_secs(2),
                    |mut running| {
                        assert_eq!(
                            fibers::TEST
                                .try_wait(&mut running, &connected, 1)
                                .expect("native connection"),
                            fibers::Wait::Reached,
                        );
                        let stream = stream
                            .insert(peer.accept_for(GUARD).expect("accept").expect("connected"));
                        stream.write_wait(Some(GUARD)).expect("write deadline");
                        stream.write_all(b"F").expect("native input");
                        stream
                            .shutdown(std::net::Shutdown::Write)
                            .expect("native EOF");
                        assert_eq!(
                            fibers::TEST
                                .try_wait(&mut running, &dispatched, 1)
                                .expect("terminal batch dispatch"),
                            fibers::Wait::Reached,
                        );
                        use dope_test::harness::signals::Progress as _;
                        assert_eq!(closed.hits(), 1);
                        assert_eq!(dropped.hits(), 1);
                        assert_eq!(dispatched.hits(), 1);
                    },
                )
            };
            assert!(matches!(result, Ok(())), "engine lifecycle");
            attempt.cancel();
        }),
        |event| reports.push(event),
        |result| match result {
            Ok(output) => output,
            Err(dope_test::scope::Error::Create(cause)) => {
                Err(cause.kind()).expect("native creation")
            }
            Err(dope_test::scope::Error::Close(cause)) => {
                Err(cause.cause().map_storage(|rejected| &rejected.cause))
                    .expect("native storage and retirement")
            }
        },
    );
    audit.checked((0, 0));
    crate::common::manifold::client::assert_reclaimed(&reports);
    reports.closed().expect("descriptor retirement");
    let stream = stream.expect("native peer");
    stream.read_wait(Some(GUARD)).expect("read deadline");
    assert_eq!(stream.read(&mut [0]).expect("peer EOF"), 0);
}
