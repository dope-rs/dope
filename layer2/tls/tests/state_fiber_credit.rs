use dope::core::executor::session::PROPAGATE;
use dope_fiber::session::Drive as _;
use rustls::ServerConnection;
use std::{mem::MaybeUninit, num::NonZero, ops::Range, time::Duration};

use dope::core::driver::{
    route::{FrameworkTag, KeyTag, Tag, kind, table::conn::Capacity},
    schedule::clock::Deadline,
    settings::{Receive, claim::Needs},
};
use dope::core::executor::drive;
use dope::core::io::transfer::Length;
use dope::manifold::network::wire::terminal;
use dope::manifold::{network::listener, timing::Balanced};
use dope::net::tcp::Tcp;
use dope::runtime::random;
use dope_fiber::net::{
    error::read::{Edge, Read},
    read::{self, Lease},
    server::{Listener, Plan},
};
use dope_test::{
    alloc::Tracker,
    harness::{Executor, peer, scenario::TIMEOUT},
    reclaim::Reports,
};
use dope_tls::tls::{
    Tls,
    endpoint::{self, ReceivePool, layout::Staged},
};
use o3::buffer::storage::{Owned, Shared, provided};
use o3::buffer::{self, hold, resident, write::consume::Consume};
use o3::mem::slot;

use crate::common::{
    fiber::{App, FIRST, MAX_CONNECTIONS, Peer},
    native::{self, Error},
    state,
};

pub mod common;

const AFTER_RELEASE: &[u8] = b"after-release";
const INDEPENDENT: &[u8] = b"independent";
const READY: &[u8] = b"ready";

#[test]
fn receive_credit() {
    let large = Receive::fixed::<128, 4096>();
    let small = Receive::fixed::<128, 1024>();
    for (recv, prefix) in [
        (large, None),
        (large, Some(FIRST)),
        (small, Some(&[b's'; 1200])),
    ] {
        run_credit(b"held-first", recv, prefix, false, false);
    }
    run_credit(&[b's'; 16_384], small, None, false, false);
    run_credit(&[b's'; 4096], small, None, true, false);
    run_credit(&[b's'; 4096], small, None, false, true);
}

fn run_credit(
    body: &'static [u8],
    recv: Receive,
    joined: Option<&'static [u8]>,
    fail: bool,
    escaped: bool,
) {
    let (end, pubkey) = Peer::try_server().expect("TLS fixture initialization");
    if fail || escaped {
        let end = if escaped {
            end.with_staged(Staged::fixed::<0>())
        } else {
            end
        };
        exercise(
            body,
            recv,
            joined,
            fail,
            escaped,
            end.with_growth(NonZero::<u32>::MIN),
            pubkey,
        );
    } else {
        exercise(body, recv, joined, fail, escaped, end, pubkey);
    }
}

fn exercise<P: ReceivePool>(
    body: &'static [u8],
    recv: Receive,
    joined: Option<&'static [u8]>,
    fail: bool,
    escaped: bool,
    end: endpoint::Config<ServerConnection, P>,
    pubkey: [u8; 32],
) {
    let bound = Peer::bind().expect("reserve TLS listener");
    let capacity = Capacity::fixed::<MAX_CONNECTIONS>();
    let plan = Plan::<Tls<ServerConnection, P>>::try_new(capacity).expect("listener storage");
    let plan = if fail {
        plan.with_receive(read::Config {
            slots: NonZero::new(MAX_CONNECTIONS as u32).expect("connection slots"),
            chunks: NonZero::<u32>::MIN,
            bytes: NonZero::<u32>::MAX,
        })
        .expect("one retained chunk per connection")
    } else {
        plan
    };
    let config = Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Balanced>())
        .expect("listener configuration");
    let mut reports = Reports::<1>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    Executor((), config.with_queues(state::QUEUES).with_receive(recv))
        .try_run(
            &mut reports,
            |scope, domains: &mut (resident::Domain, ()), seed| {
                let (seed, routes) = seed.split();
                let route = routes.split().1.rank::<0>();
                let hash = random::HashState::new(scope.driver(), listener::Domain::DEFAULT);
                let budget = domains
                    .0
                    .try_budget(4096, seed.split().1)
                    .expect("one driver-owned resident domain");
                let store = plan
                    .try_build(scope.driver().storage())
                    .expect("listener port must initialize");
                let Ok(wire) = plan.wire_domain().bind(end);
                let config = Peer::config(bound, MAX_CONNECTIONS, wire);
                let addr = config.bound.local_addr();
                let mut rejected = Vec::new();
                let watch = listener::Watch::new();
                let pool = Listener::<KeyTag<0>, Tcp, Tls<ServerConnection, P>, _>::adopt(
                    &store,
                    config,
                    |cause| rejected.push(cause),
                    hash,
                    &watch,
                    scope.driver(),
                    (route, &mut domains.1),
                )
                .expect("TLS listener must be adopted");
                let accept = pool.handle();
                let clock = scope.driver().driver_ref().clock();
                peer::Peer::at(addr)
                    .with_many::<2, _, _>(
                        move |[held, other]| {
                            let mut held = Peer::establish(held, pubkey)?;
                            let mut other = Peer::establish(other, pubkey)?;
                            if fail {
                                other.try_send(READY)?;
                                assert_eq!(held.try_recv()?, READY);
                            }
                            if let Some(prefix) = joined {
                                let mut wire = held.seal(prefix)?;
                                wire.extend_from_slice(&held.seal(body)?);
                                held.socket.write_all(&wire).map_err(Error::Peer)?;
                            } else {
                                held.try_send(body)?;
                            }
                            if fail {
                                other.try_send(INDEPENDENT)?;
                                assert_eq!(held.try_recv()?, READY);
                                held.try_send(AFTER_RELEASE)?;
                            } else {
                                assert_eq!(other.try_recv()?, READY);
                                held.try_send(AFTER_RELEASE)?;
                                other.try_send(INDEPENDENT)?;
                            }
                            if escaped {
                                assert_eq!(held.try_recv()?, READY);
                                for peer in [&mut held, &mut other] {
                                    peer.tls.send_close_notify();
                                    native::write(&mut peer.tls, peer.socket)?;
                                }
                            }
                            Ok::<(), Error>(())
                        },
                        |peers| {
                            let driven = PROPAGATE.run(scope, App { pool }, TIMEOUT, |app| {
                                let held = app.drive((), accept.accept());
                                let held = held.expect("drive held connection accept");
                                let mut held = held.ok().expect("accept held connection");
                                let other = app.drive((), accept.accept());
                                let other = other.expect("drive independent connection accept");
                                let mut other = other.ok().expect("accept independent connection");

                                let warm = if fail {
                                    let warm = app
                                        .drive((), other.read())
                                        .expect("drive receive credit")
                                        .ok()
                                        .flatten()
                                        .expect("provided receive credit");
                                    assert_eq!(AsRef::<[u8]>::as_ref(&*warm), READY);
                                    assert!(matches!(
                                        app.drive((), held.write_all(READY)),
                                        Ok(Ok(()))
                                    ));
                                    Some(warm)
                                } else {
                                    None
                                };

                                let result = app.drive((), held.read());
                                let first = result.expect("drive first record read");
                                let mut first = first
                                    .map_err(|cause| {
                                        format!("{:?}", cause.map_ref(terminal::Error::causes))
                                    })
                                    .expect("read first TLS record")
                                    .expect("peer must supply first record")
                                    .bill();
                                if let Some(prefix) = joined {
                                    Tracker::no_alloc(|| {
                                        let slot = recv.buffer_len().into_nonzero().get() as usize;
                                        let total = prefix.len() + body.len();
                                        assert_eq!(Length::len(&*first).into_raw(), total);
                                        let head = first.remaining();
                                        let staged = if prefix.len() > slot {
                                            assert_eq!(head, prefix.len());
                                            let range = 1..prefix.len() - 1;
                                            let saved = retain(&first, &budget, range)
                                                .expect("retain staged interval");
                                            assert_eq!(budget.resident(), 0);
                                            Some(saved)
                                        } else {
                                            assert_eq!(head, total);
                                            None
                                        };
                                        let start = AsRef::<[u8]>::as_ref(&*first).as_ptr();
                                        assert!(
                                            buffer::View::new(&*first).as_ref().starts_with(prefix),
                                            "coalesced plaintext keeps its prefix",
                                        );
                                        assert_eq!(first.remaining(), head);
                                        assert_eq!(AsRef::<[u8]>::as_ref(&*first).as_ptr(), start);
                                        Consume::try_consume(&mut first, prefix.len())
                                            .expect("first coalesced prefix");
                                        assert_eq!(first.remaining(), body.len());
                                        assert_eq!(buffer::View::new(&*first).as_ref(), body);
                                        if let Some(staged) = staged {
                                            let range = 2..body.len() - 1;
                                            let plain = retain(&first, &budget, range)
                                                .expect("retain plaintext interval");
                                            assert_eq!(
                                                staged.as_ref(),
                                                &prefix[1..prefix.len() - 1]
                                            );
                                            assert_eq!(plain.as_ref(), &body[2..body.len() - 1]);
                                            assert_eq!(budget.resident(), slot);
                                            drop(plain);
                                            assert_eq!(budget.resident(), 0);
                                        }
                                    });
                                    let view =
                                        first.view().get(1..body.len()).expect("retained subrange");
                                    let mut copy =
                                        MaybeUninit::<Owned<resident::Budget<'_>>>::uninit();
                                    let copy = hold::raw::Retain::try_copy(
                                        view,
                                        budget,
                                        slot::Vacant::new(&mut copy),
                                    )
                                    .expect("copy the selected TLS bytes");
                                    assert_eq!(copy.as_ref(), &body[1..]);
                                    assert_ne!(copy.as_ref().as_ptr(), view.as_slice().as_ptr());
                                }
                                assert_eq!(first.as_ref(), body);

                                let result = match warm {
                                    Some(warm) => {
                                        drop(warm);
                                        Tracker::fail_after(0, || app.drive((), other.read()))
                                    }
                                    None => {
                                        assert!(matches!(
                                            app.drive((), other.write_all(READY)),
                                            Ok(Ok(()))
                                        ));
                                        if escaped {
                                            let count = first.remaining();
                                            let saved = retain(&first, &budget, 0..count)
                                                .expect("retain staged backing");
                                            first.consume_max(count);
                                            let saved = saved
                                                .try_owned()
                                                .expect("staged backing owns its pool slot");
                                            drop(first);
                                            let at = Deadline::from(clock.now());
                                            let guard = Duration::from_millis(50);
                                            assert!(matches!(
                                                app.drive((at, guard), other.read()),
                                                Err(drive::Error::Timeout)
                                            ));
                                            assert_eq!(saved.as_ref(), body);
                                            drop(saved);
                                            for (stream, expected) in [
                                                (&mut other, INDEPENDENT),
                                                (&mut held, AFTER_RELEASE),
                                            ] {
                                                let mut next = app
                                                    .drive(TIMEOUT, stream.read())
                                                    .expect("released stage resumes receive")
                                                    .map_err(|cause| {
                                                        format!(
                                                            "{:?}",
                                                            cause.map_ref(terminal::Error::causes)
                                                        )
                                                    })
                                                    .expect("receive after final owner drop")
                                                    .expect("peer record");
                                                assert_eq!(next.as_ref(), expected);
                                                next.try_consume(expected.len())
                                                    .expect("consume resumed peer record");
                                            }
                                            assert!(matches!(
                                                app.drive(TIMEOUT, held.write_all(READY)),
                                                Ok(Ok(()))
                                            ));
                                            peers
                                                .finish()
                                                .expect("join after both records")
                                                .expect("TLS peer shutdown");
                                            for stream in [&mut held, &mut other] {
                                                assert!(matches!(
                                                    app.drive(TIMEOUT, stream.read()),
                                                    Ok(Ok(None))
                                                ));
                                            }
                                            return;
                                        }

                                        app.drive((), other.read())
                                    }
                                };
                                let probe = result.expect("drive independent record read");
                                if fail {
                                    let cause = match probe {
                                        Err(Read::Edge(Edge::Wire(cause))) => Some(cause),
                                        _ => None,
                                    }
                                    .expect("exact receive pool allocation failure");
                                    assert!(matches!(
                                        cause.into_parts(),
                                        (
                                            dope_tls::Error::Allocation(
                                                o3::alloc::Error::Exhausted
                                            ),
                                            None
                                        )
                                    ));
                                    assert_eq!(AsRef::<[u8]>::as_ref(&*first), body);
                                } else {
                                    let probe = probe
                                        .map_err(|cause| {
                                            format!("{:?}", cause.map_ref(terminal::Error::causes))
                                        })
                                        .expect("read independent TLS record")
                                        .expect("peer must supply independent record");
                                    Tracker::no_alloc(move || {
                                        let mut probe = probe;
                                        assert_eq!(probe.as_ref(), INDEPENDENT);
                                        probe
                                            .try_consume(INDEPENDENT.len())
                                            .expect("consume independent plaintext");
                                        assert_eq!(probe.remaining(), 0);
                                    });
                                }

                                let saved = Tracker::no_alloc(|| {
                                    assert_eq!(
                                        buffer::View::new(&*first).as_ref(),
                                        body,
                                        "the receive owner lends its current head",
                                    );
                                    assert_eq!(
                                        first.remaining(),
                                        body.len(),
                                        "the lent head is not consumed"
                                    );
                                    assert_eq!(AsRef::<[u8]>::as_ref(&*first), body);
                                    Consume::try_consume(&mut first, 2)
                                        .expect("two bytes fit the owned current head");
                                    assert_eq!(first.remaining(), body.len() - 2);
                                    assert_eq!(buffer::View::new(&*first).as_ref(), &body[2..],);
                                    let count = first.remaining();
                                    let saved = retain(&first, &budget, 0..count)?;
                                    first.consume_max(count);
                                    assert_eq!(first.remaining(), 0);
                                    assert!(buffer::View::new(&*first).as_ref().is_empty());
                                    assert_eq!(Consume::try_consume(&mut first, 0,), Ok(()),);
                                    drop(first);
                                    Ok::<_, hold::Error>(saved)
                                });
                                let saved = saved.expect("retain admitted plaintext owner");
                                assert_eq!(saved.as_ref(), &body[2..]);
                                if fail {
                                    assert!(matches!(
                                        app.drive((), held.write_all(READY)),
                                        Ok(Ok(()))
                                    ));
                                }
                                peers
                                    .finish()
                                    .expect("join after peer records")
                                    .expect("TLS peer exchange");
                                if body.len() > recv.buffer_len().into_nonzero().get() as usize {
                                    assert_eq!(
                                        budget.resident(),
                                        0,
                                        "staged pool backing is already owned"
                                    );
                                }
                                let result = app.drive((), held.read());
                                let next = result.expect("drive resumed record read");
                                let next = next
                                    .map_err(|cause| {
                                        format!("{:?}", cause.map_ref(terminal::Error::causes))
                                    })
                                    .expect("read resumed TLS record")
                                    .expect("peer must supply resumed record");
                                Tracker::no_alloc(move || {
                                    let mut next = next;
                                    assert_eq!(next.as_ref(), AFTER_RELEASE);
                                    next.try_consume(AFTER_RELEASE.len())
                                        .expect("consume resumed plaintext");
                                    assert_eq!(next.remaining(), 0);
                                });

                                assert_eq!(
                                    saved.as_ref(),
                                    &body[2..],
                                    "resuming preserves the retained owner"
                                );
                                Tracker::no_alloc(|| drop(saved));
                                assert_eq!(
                                    budget.resident(),
                                    0,
                                    "last owner returns resident credit"
                                );
                            });
                            assert!(driven.is_ok(), "drive retained credit");
                        },
                    )
                    .expect("spawn TLS clients");
                assert!(rejected.is_empty(), "TLS open failed");
            },
        )
        .expect("native lifecycle");
    reports.assert_empty();
}

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

fn retain<'d, P: ReceivePool, B: resident::Payer>(
    lease: &Lease<'_, '_, 'd, Tls<ServerConnection, P>, provided::raw::Paid<B>>,
    budget: &resident::Budget<'d, B>,
    range: Range<usize>,
) -> Result<Shared<resident::State<'d>>, hold::Error> {
    let input = &**lease;
    let bytes = &input.as_ref()[range.clone()];
    assert!(!bytes.is_empty());
    let mut saved = MaybeUninit::<Shared<resident::State<'d>>>::uninit();
    let saved = hold::raw::Retain::try_retain(
        input.view().get(range).expect("admitted retention"),
        *budget,
        slot::Vacant::new(&mut saved),
    )?
    .into_inner();
    assert_eq!(saved.as_ref(), bytes);
    assert_eq!(saved.as_ref().as_ptr(), bytes.as_ptr());
    Ok(saved)
}
