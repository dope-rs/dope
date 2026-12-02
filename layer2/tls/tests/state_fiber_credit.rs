use std::{mem::MaybeUninit, num::NonZero, time::Duration};

use dope::core::driver::{
    route::{FrameworkTag, KeyTag, Tag, kind, table::conn::Capacity},
    settings::{self, Receive, claim::Needs},
    storage,
};
use dope::core::executor::drive;
use dope::core::io::socket;
use dope::manifold::network::wire::terminal;
use dope::manifold::{network::listener, timing::Balanced};
use dope::net::tcp::Tcp;
use dope::runtime::random;
use dope_fiber::{
    net::{
        error::read::Read,
        read::{self, Lease},
        server::{Config, Listener, Plan},
    },
};
use dope_test::{
    alloc::Tracker,
    harness::{peer, scenario::TIMEOUT},
    reclaim::Reports,
};
use dope_tls::tls::{Tls, endpoint::layout::Staged, roles::Server};
use o3::buffer::{self, hold, resident, storage::Shared, write::consume::Consume};

use crate::common::{
    fiber::{App, Bound, FIRST, MAX_CONNECTIONS, Peer},
    native::Error,
    state,
};

pub mod common;

type Wire = Tls<Server>;
const AFTER_RELEASE: &[u8] = b"after-release";
const INDEPENDENT: &[u8] = b"independent";
const READY: &[u8] = b"ready";

#[test]
fn provided_credit() {
    let recv = Receive::fixed::<128, 4096>();
    run_credit(b"held-first", recv, false, false, false);
}

#[test]
fn staged_credit() {
    let recv = Receive::fixed::<128, 1024>();
    run_credit(&[b's'; 16_384], recv, false, false, false);
}

#[test]
fn coalesced_credit() {
    let recv = Receive::fixed::<128, 4096>();
    run_credit(b"held-first", recv, true, false, false);
}

#[test]
fn retains_on_oom() {
    let recv = Receive::fixed::<128, 1024>();
    run_credit(&[b's'; 4096], recv, false, true, false);
}

#[test]
fn staged_final_owner() {
    let recv = Receive::fixed::<128, 1024>();
    run_credit(&[b's'; 4096], recv, false, false, true);
}

fn run_credit(body: &'static [u8], recv: Receive, joined: bool, fail: bool, escaped: bool) {
    let (end, pubkey) = Peer::try_server().expect("TLS fixture initialization");
    let end = if fail {
        end.with_growth(NonZero::<u32>::MIN)
    } else if escaped {
        end.with_staged(Staged::fixed::<0>())
            .with_growth(NonZero::<u32>::MIN)
    } else {
        end
    };
    let (bound, addr) = Bound::try_new().expect("reserve TLS listener").into_parts();
    let capacity = Capacity::fixed::<MAX_CONNECTIONS>();
    let plan = Plan::<Wire>::try_new(capacity).expect("listener storage");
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
    dope_test::run_with(
        config
            .with_queues(state::QUEUES)
            .with_receive(recv)
            .with_domains(settings::Domain::ONE),
        storage::Value::new(&plan),
        (),
        &mut reports,
        move |(), storage, scope| {
            let hash = random::HashState::new(scope.driver(), listener::Domain::DEFAULT);
            let plan = *storage.pinned().get_ref();
            let budget = scope
                .driver()
                .storage()
                .budget(storage::Resident::bytes(4096))
                .expect("one driver-owned resident domain");
            let store = plan
                .try_build(scope.driver().storage())
                .expect("listener port must initialize");
            let config = Config {
                direct_flights: MAX_CONNECTIONS.into(),
                bind: addr,
                backlog: socket::Backlog::fixed::<16>(),
                stream: Default::default(),
                transport: Default::default(),
                egress: Default::default(),
                bound,
                wire: {
                    let Ok(edge) = plan.wire_domain().bind(end);
                    edge
                },
            };
            let mut rejected = Vec::new();
            let watch = listener::Watch::new();
            let pool = Listener::<KeyTag<0>, Tcp, Wire, _>::adopt(
                &store,
                config,
                |cause| rejected.push(cause),
                hash,
                &watch,
                scope.driver(),
            )
            .expect("TLS listener must be adopted");
            let accept = pool.handle();
            peer::Peer::at(addr)
                .with_many::<2, _, _>(
                    move |[held, other]| {
                        let mut held = Peer::establish(held, pubkey)?;
                        let mut other = Peer::establish(other, pubkey)?;
                        if fail {
                            other.try_send(READY)?;
                            assert_eq!(held.try_recv()?, READY);
                        }
                        if joined {
                            let mut wire = held.seal(FIRST)?;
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
                        Ok::<(), Error>(())
                    },
                    |peers| {
                        let driven =
                            scope.with_quiesce(App { pool }, TIMEOUT, |app| {
                                let held = app.drive(accept.accept());
                                let held = held.expect("drive held connection accept");
                                let mut held = held.ok().expect("accept held connection");
                                let other = app.drive(accept.accept());
                                let other = other.expect("drive independent connection accept");
                                let mut other = other.ok().expect("accept independent connection");

                                let warm = if fail {
                                    let warm = app
                                        .drive(other.read())
                                        .expect("drive receive credit")
                                        .ok()
                                        .flatten()
                                        .expect("provided receive credit");
                                    assert_eq!(AsRef::<[u8]>::as_ref(&*warm), READY);
                                    assert!(matches!(
                                        app.drive(held.write_all(READY)),
                                        Ok(Ok(()))
                                    ));
                                    Some(warm)
                                } else {
                                    None
                                };

                                let result = app.drive(held.read());
                                let first = result.expect("drive first record read");
                                let mut first = first
                                    .map_err(|cause| {
                                        format!("{:?}", cause.map_ref(terminal::Error::causes))
                                    })
                                    .expect("read first TLS record")
                                    .expect("peer must supply first record");
                                if joined {
                                    let ((), alloc) = Tracker::usage(|| {
                                        assert_eq!(
                                            first.remaining(),
                                            FIRST.len() + body.len()
                                        );
                                        let start = AsRef::<[u8]>::as_ref(&*first).as_ptr();
                                        assert!(
                                            buffer::View::new(&*first).as_ref()
                                                .starts_with(FIRST),
                                            "coalesced plaintext keeps its prefix",
                                        );
                                        assert_eq!(
                                            first.remaining(),
                                            FIRST.len() + body.len()
                                        );
                                        assert_eq!(AsRef::<[u8]>::as_ref(&*first).as_ptr(), start);
                                        Consume::try_consume(&mut first, FIRST.len())
                                            .expect("first coalesced prefix");
                                        assert_eq!(first.remaining(), body.len());
                                        let next = buffer::View::new(&*first);
                                        let next = next.as_ref();
                                        assert_eq!(next, body);
                                    });
                                    assert_eq!(alloc, (0, 0));
                                }
                                assert_eq!(first.as_ref(), body);

                                let result = match warm {
                                    Some(warm) => {
                                        drop(warm);
                                        Tracker::fail_after(0, || app.drive(other.read()))
                                    }
                                    None => {
                                        assert!(matches!(
                                            app.drive(other.write_all(READY)),
                                            Ok(Ok(()))
                                        ));
                                        if escaped {
                                            let saved = retain(&mut first, &budget)
                                                .expect("retain staged backing")
                                                .try_owned()
                                                .expect("staged backing owns its pool slot");
                                            drop(first);
                                            peers
                                                .finish()
                                                .expect("join after both peers sent")
                                                .expect("TLS peer exchange");
                                            assert!(matches!(
                                                app.drive_for(
                                                    Duration::from_millis(50),
                                                    other.read(),
                                                ),
                                                Err(drive::Error::Timeout)
                                            ));
                                            assert_eq!(saved.as_ref(), body);
                                            drop(saved);
                                            for (stream, expected) in [
                                                (&mut other, INDEPENDENT),
                                                (&mut held, AFTER_RELEASE),
                                            ] {
                                                let mut next = app
                                                    .drive_for(TIMEOUT, stream.read())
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
                                            return;
                                        }

                                        app.drive(other.read())
                                    }
                                };
                                let probe = result.expect("drive independent record read");
                                if fail {
                                    let cause = match probe {
                                        Err(Read::Wire(cause)) => Some(cause),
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
                                    let ((), alloc) = Tracker::usage(move || {
                                        let mut probe = probe;
                                        assert_eq!(probe.as_ref(), INDEPENDENT);
                                        probe
                                            .try_consume(INDEPENDENT.len())
                                            .expect("consume independent plaintext");
                                        assert_eq!(probe.remaining(), 0);
                                    });
                                    assert_eq!(alloc, (0, 0));
                                }

                                let (saved, alloc) = Tracker::usage(|| {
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
                                    assert_eq!(
                                        buffer::View::new(&*first).as_ref(),
                                        &body[2..],
                                    );
                                    let saved = retain(&mut first, &budget);
                                    assert_eq!(first.remaining(), 0);
                                    assert!(
                                        buffer::View::new(&*first).as_ref()
                                            .is_empty()
                                    );
                                    assert_eq!(Consume::try_consume(&mut first, 0,), Ok(()),);
                                    drop(first);
                                    saved
                                });
                                assert_eq!(alloc, (0, 0));
                                let saved = saved.expect("retain admitted plaintext owner");
                                assert_eq!(saved.as_ref(), &body[2..]);
                                if fail {
                                    assert!(matches!(
                                        app.drive(held.write_all(READY)),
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
                                let result = app.drive(held.read());
                                let next = result.expect("drive resumed record read");
                                let next = next
                                    .map_err(|cause| {
                                        format!("{:?}", cause.map_ref(terminal::Error::causes))
                                    })
                                    .expect("read resumed TLS record")
                                    .expect("peer must supply resumed record");
                                let ((), alloc) = Tracker::usage(move || {
                                    let mut next = next;
                                    assert_eq!(next.as_ref(), AFTER_RELEASE);
                                    next.try_consume(AFTER_RELEASE.len())
                                        .expect("consume resumed plaintext");
                                    assert_eq!(next.remaining(), 0);
                                });
                                assert_eq!(alloc, (0, 0));

                                assert_eq!(
                                    saved.as_ref(),
                                    &body[2..],
                                    "resuming preserves the retained owner"
                                );
                                let ((), alloc) = Tracker::usage(|| drop(saved));
                                assert_eq!(alloc, (0, 0));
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
    );
    assert!(
        reports
            .events()
            .expect("reclamation observations")
            .is_empty(),
        "unexpected reclaimed completions: {reports:?}"
    );
}

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

fn retain<'d>(
    lease: &mut Lease<'_, '_, 'd, Wire>,
    budget: &resident::Budget<'d>,
) -> Result<Shared<resident::State<'d>>, hold::Error> {
    let input = &**lease;
    let bytes = input.as_ref();
    assert!(!bytes.is_empty());
    let mut saved = MaybeUninit::<Shared<resident::State<'d>>>::uninit();
    hold::raw::Retain::try_retain(buffer::View::new(input), budget, &mut saved)?;
    // SAFETY: successful retention initialized this exact output once.
    let saved = unsafe { saved.assume_init() };
    assert_eq!(saved.as_ref(), bytes);
    assert_eq!(saved.as_ref().as_ptr(), bytes.as_ptr());
    let count = bytes.len();
    lease.consume_max(count);
    Ok(saved)
}
