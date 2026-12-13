use dope::{
    core::{
        driver::{
            life::{self, domain},
            result::poll,
            settings::Config,
        },
        executor::{drive, session},
    },
    runtime::process,
};
use dope_sys::table::token::Encoded;
use dope_sys::thread::Join;
use dope_test::{reclaim::Events, setup::profile};

use std::{
    mem::MaybeUninit,
    os::{fd::AsFd as _, unix::net},
};

use dope_sys::probe::Probe;
use dope_sys::{
    Errno,
    engine::{Port as _, Queue as _, shutdown},
    io::{Close as _, Retry as _, reactor::submit},
    memory::Receive,
    ring::{
        create,
        map::{self, Unmap as _},
    },
};
use dope_uring::Backend;
use dope_uring::reactor::ring::{teardown, wait};
use o3::mem::slot::Vacant;

use crate::common::{
    cleanup::{
        Host,
        schedule::{Error, Failure},
        try_create,
    },
    ring::seccomp::Filter,
};

type Token = Encoded<Host>;
use dope_sys::ring::create::Primary;
type Resources<P> = teardown::Resources<Token, Receive, P>;
type Target = <Backend as submit::Control>::Target;

#[test]
fn retire_owner() {
    use dope::core::{
        driver::{
            retained::flight,
            route::{KeyTag, indices::SlotIndex},
        },
        io::socket::{self, install::Install},
    };
    use dope_test::setup::support::Targets as _;
    use std::net::Ipv4Addr;

    let denied = Errno::try_from(libc::EPERM).expect("errno");
    for filter in [Filter::Cancel, Filter::Controls, Filter::Submit] {
        Join::scope(
            move || {
                let mut place = domain::Place::default();
                let driver = domain::Generation::try_new(
                    Config::for_profile::<profile::Datagram<2, 8>>(),
                    &mut place,
                )
                .unwrap_or_else(|error| panic!("{:?}", error.kind()));
                let submit = matches!(filter, Filter::Submit);
                let expected = life::Failure {
                    cause: shutdown::Cause::File(if submit {
                        poll::Cause::Submit(denied)
                    } else {
                        poll::Cause::Cancel(denied)
                    }),
                    release: None,
                };
                let payload = Vec::from(*b"retained");
                let pointer = payload.as_ptr();
                if matches!(filter, Filter::Cancel) {
                    let result = driver.run(
                        (),
                        payload,
                        |value, _, core, _: &mut (), _| {
                            let output = session::PROPAGATE.run(core, (), (), |_| {
                                filter.install().expect("deny synchronous cancel");
                                value
                            });
                            assert!(matches!(
                                session::PROPAGATE.run(core, (), (), |_| ()),
                                Err(session::Error::Drive(drive::Error::Retired))
                            ));
                            output
                        },
                        &mut Events::default(),
                    );
                    let cause = result.err().expect("denied retirement");
                    assert!(matches!(cause.output(), Err(session::Error::Quiesce {
                        output, drive: drive::Error::Retired, disarm: None
                    }) if output.as_ptr() == pointer && output == b"retained"));
                    assert_eq!(cause.failure(), domain::Failure::Retired(expected));
                    return;
                }
                let (errors, attempts) = Failure::try_inject(|| {
                    let mut result = driver.run(
                        (),
                        payload,
                        |value, _, core, _: &mut (), _| {
                            let driver = core.driver();
                            let (socket, _) = Install::bind_udp(
                                driver,
                                (Ipv4Addr::LOCALHOST, 0).into(),
                                socket::Config::<false>::for_datagram(None),
                            )
                            .expect("bind");
                            let target = driver
                                .driver_ref()
                                .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
                            let need =
                                flight::Need::<KeyTag<1>>::new(flight::Capacity::fixed::<1>());
                            let slots = driver
                                .storage()
                                .try_flights(need)
                                .expect("receive storage")
                                .slots();
                            drop(slots.recv(driver, &socket, target).expect("submit receive"));
                            let (_, life, schedule) = core.split();
                            assert!(matches!(
                                life.commit(schedule.begin().reactor()),
                                Ok(poll::Commit::Drained)
                            ));
                            assert!(core.try_boot().is_err());
                            if submit {
                                Filter::Controls.install().expect("deny registration");
                            }
                            filter.install().expect("deny retirement");
                            value
                        },
                        &mut Events::default(),
                    );
                    let mut errors = [None, None];
                    for fault in &mut errors {
                        let Err(domain::Error::Close(state)) = result else {
                            panic!("lost retry owner")
                        };
                        assert_eq!(state.retired(), Some(expected));
                        assert!(matches!(state.result(), Ok(bytes) if bytes.as_ptr() == pointer));
                        let shutdown::Failure::Backend(error) = state.failure() else {
                            panic!("wrong unmap")
                        };
                        *fault = Some(Failure::try_from(error).expect("ring mapping"));
                        result = state.try_close();
                    }
                    let Err(domain::Error::Retired {
                        result: Ok(bytes),
                        failure,
                    }) = result
                    else {
                        panic!("lost retirement")
                    };
                    assert_eq!(bytes.as_ptr(), pointer);
                    assert_eq!(bytes, b"retained");
                    assert_eq!(failure, expected);
                    errors
                })
                .expect("ordered cleanup");
                assert_eq!(errors, attempts.map(Some));
            },
            process::STACK,
            |join| join.finish(),
        )
        .expect("retired worker");
    }
}

#[test]
fn reserves_terminal_slot() {
    use crate::common::cleanup::backend::{Open, Owner};
    use dope_uring::reactor::register::Sentinel;
    use o3::base::num::bounded::raw::U32;

    let mut config = Owner::config();
    let files = U32::exact::<{ 1 << 20 }>();
    config.files = files;
    let rejected = Owner::try_open(config).err().expect("capacity");
    assert!(matches!(
        *rejected,
        Open::Refused(cause) if cause == Primary::Register(Sentinel::Capacity(files)).into()
    ));
}

#[test]
fn full_table() {
    use dope::core::driver::{route::indices::SlotIndex, settings::FileSlots};
    use dope_sys::io::reactor::submit::Target as _;
    use o3::base::num::bounded;

    assert_eq!(FileSlots::per_worker(usize::MAX), (1 << 20) - 1);
    assert_eq!(FileSlots::per_worker(257), 256);
    let limit = FileSlots::fixed::<0, { 1 << 20 }>().capacity();
    assert!(limit.contains(SlotIndex::fixed::<{ (1 << 20) - 1 }>()));
    assert!(!limit.contains(SlotIndex::fixed::<{ 1 << 20 }>()));

    let capacity = FileSlots::fixed::<1, 256>().capacity().count().raw();
    assert_eq!(capacity, 257);
    let files = bounded::raw::U32::<1, { 1 << 24 }>::new(capacity).expect("file count");
    let range = bounded::raw::U32::<1, { 1 << 24 }>::exact::<2>();
    let mut ring = Host::try_ring().expect("file table ring");
    ring.prepare(files, Some(range))
        .expect("file table and range");
    let last = Target::from_le([0, 1, 0]);
    let (first, second) = net::UnixStream::pair().expect("distinct descriptors");
    for socket in [first, second] {
        let occupied = ring
            .registry()
            .occupy(last, socket.as_fd())
            .expect("last file slot");
        assert_eq!(occupied.slot(), last);
        assert!(ring.registry().try_remove(occupied).is_ok());
    }
    assert!(ring.try_close().is_ok());
}

#[test]
fn probe_faults() {
    use crate::common::cleanup::backend::{Open, Owner};
    use dope_sys::{engine::raw::Native, probe::Cause, ring::prepare::inspect::Unsupported};

    for opcode in [true, false] {
        Join::scope(
            move || {
                let primary: <Backend as Native>::Refuse<Token, Receive> = if opcode {
                    let mut ring = Host::try_ring().expect("probe reference ring");
                    Filter::Probe.install().expect("empty opcode probe");
                    let failure = ring.inspect().err().expect("unsupported opcode");
                    assert!(matches!(failure, Unsupported::Opcode(_)));
                    assert!(ring.try_close().is_ok());
                    failure.into()
                } else {
                    let denied = Errno::try_from(libc::EPERM).expect("positive errno");
                    Filter::Wait(denied).install().expect("deny probe wait");
                    Cause::Enter {
                        probe: Probe::DirectSocket,
                        error: denied.into(),
                    }
                    .into()
                };
                let (reported, faults) = Failure::try_inject(|| {
                    let failed = Owner::try_open(Owner::config())
                        .err()
                        .expect("startup blocked");
                    let Open::Cleanup(state) = *failed else {
                        unreachable!("cleanup")
                    };
                    let mut place = MaybeUninit::uninit();
                    Failure::retry(Vacant::new(&mut place).insert(state), primary)
                        .expect("probe failure retained")
                })
                .expect("probe closure retries two unmaps");
                let actual = reported.map(|cause| match cause {
                    create::Failure::Storage(map::Storage::Ring(fault)) => Ok(Failure::from(fault)),
                    other => Err(other),
                });
                assert_eq!(actual, faults.map(Ok));
            },
            process::STACK,
            |join| join.finish(),
        )
        .expect("isolated probe fault");
    }
}

#[test]
fn retains_setup_primary() {
    use dope_sys::memory::Cleanup as _;

    let (reported, faults) = Failure::try_inject(|| {
        let Err(create::Error::Cleanup(state)) = try_create::<u64, 8, 4>(false) else {
            panic!("missing backing cleanup");
        };
        let primary = state.primary();
        assert!(
            matches!(primary, create::Cause::Setup(error) if error.code().get() == libc::EINVAL)
        );
        let mut place = MaybeUninit::uninit();
        let state = Vacant::new(&mut place).insert(state);
        Failure::retry(state, primary).expect("setup retains its primary error")
    })
    .expect("two injected backing unmaps");
    assert_eq!(reported.map(Failure::from), faults);
}

#[test]
fn retains_resource_primary() {
    use dope_sys::memory::{self, buffer::canary::Storage as _};
    use dope_uring::reactor::buffers::probe::Canary;

    let primary = Primary::Memory(memory::Error::Length {
        element: 41,
        count: 43,
    });
    for buffered in [false, true] {
        let ring = Host::try_ring().expect("cleanup ring");
        let canary = buffered.then(|| Canary::<Receive>::new().expect("mapped canary"));
        let (reported, attempts) = Failure::try_inject(|| {
            let mut place = MaybeUninit::uninit();
            let slot = Vacant::new(&mut place);
            let state = match canary {
                Some(buffer) => Resources::canary(ring, primary, buffer, slot),
                None => Resources::close_ring(ring, primary, slot),
            }
            .err()
            .expect("retained resource");
            Failure::retry(state, primary).expect("original length failure")
        })
        .expect("two failed unmaps");
        let actual = reported.map(|cause| match (buffered, cause) {
            (true, create::Failure::Memory(error)) => {
                Failure::try_from(error).expect("buffer unmap")
            }
            (false, create::Failure::Storage(map::Storage::Ring(fault))) => fault.into(),
            other => panic!("{other:?}"),
        });
        assert_eq!(actual, attempts);
    }
}

#[test]
fn retains_removed_slot() {
    use dope_sys::io::reactor::submit::Target as _;
    use o3::base::num::bounded;

    Join::scope(
        || {
            let mut ring = Host::try_ring().expect("removal ring");
            ring.registry()
                .sparse_files(bounded::raw::U32::<1, { u32::MAX }>::exact::<2>())
                .expect("removal file table");
            let sockets = net::UnixStream::pair().expect("removal socket pair");
            let slot = Target::from_le([0; 3]);
            let file = ring
                .registry()
                .occupy(slot, sockets.0.as_fd())
                .expect("occupied removal slot");
            Filter::Controls.install().expect("deny file update");
            let failed = ring
                .registry()
                .try_remove(file)
                .err()
                .expect("removal denied");
            assert_eq!(failed.failure.code().get(), libc::EPERM);
            let (reported, faults) = Failure::try_inject(|| {
                let state =
                    wait::Released::<Token, Receive, _>::raw(ring, failed.file, failed.failure)
                        .err()
                        .expect("file removal unmap failure");
                let mut place = MaybeUninit::uninit();
                let state = Vacant::new(&mut place).insert(state);
                Failure::retry(state, (failed.failure, slot))
                    .expect("removal retains its primary error and slot")
            })
            .expect("two injected unmaps");
            assert_eq!(reported.map(Failure::try_from), faults.map(Ok));
        },
        process::STACK,
        |join| join.finish(),
    )
    .expect("refused removal retains the occupied slot");
}

#[test]
fn close_frees_registration() {
    for attempt in 0..128 {
        let ring = try_create::<u64, 8, 16>(false).expect("ring fixture");
        let mut place = MaybeUninit::uninit();
        let ring = ring
            .try_register(Vacant::new(&mut place))
            .expect("ring registration");
        assert!(
            ring.try_close().is_ok(),
            "ring close failed at iteration {attempt}"
        );
    }
}

#[test]
fn release_keeps_mappings() {
    for denied in [true, false] {
        Join::scope(
        move || {
            let ring = try_create::<u64, 2, 4>(false).expect("ring fixture");
            let mut place = MaybeUninit::uninit();
            let ring = ring
                .try_register(Vacant::new(&mut place))
                .expect("ring registration");
            if denied {
                Filter::Unregister.install().expect("deny unregister");
            }
            let unmaps = Failure::try_inject(|| {
                let state = ring.try_close().err().expect("first failure");
                let first = state.failure();
                let (owner, cause) = state.recover().into_parts();
                assert_eq!(cause, first);
                if denied {
                    assert!(matches!(first, map::Storage::Unregister(error) if error.code().get() == libc::EPERM));
                } else {
                    Filter::Unregister.install().expect("deny repeated unregister");
                }
                let state = owner.try_close().err().expect("retry failure");
                let second = state.failure();
                if denied {
                    assert_eq!(second, first);
                } else {
                    let (owner, cause) = state.recover().into_parts();
                    assert_eq!(cause, second);
                    assert!(owner.try_close().is_ok(), "mapping cleanup completes");
                }
                [first, second]
            });
            if denied {
                assert!(matches!(unmaps, Err(Error::Missing([None, None]))));
            } else {
                let (reported, attempts) = unmaps.expect("two mapping failures");
                assert_eq!(reported.map(Failure::try_from), attempts.map(Ok));
            }
        },
        process::STACK,
        |join| join.finish(),
    )
    .expect("mapping owner remains on its filtered thread");
    }
}

#[test]
fn close_modes() {
    use std::{cell::Cell, time::Duration};

    use crate::common::{
        cleanup::{Echo, backend::Owner},
        options::Options,
    };
    use dope_sys::{
        engine::admit::{self, Chain, Service as _},
        io::{reactor::submit::Control as _, socket::option},
        table::{reclaim::Kind, token::Codec},
    };
    use o3::depot::{capacity::Limit, raw::Proof};

    let owner = Owner::try_ready().expect("tuning ring");
    let (mut owner, auth) =
        admit::Authority::install(unsafe { Proof::initialized(admit::Boot(owner, Host)) });
    let capacity = Owner::config().submit.get();
    let tune = Owner::tune();
    let wait = Some(Duration::from_secs(1));
    let solo = (1 << 56) | 2;
    for (kind, width, echo) in [
        (Kind::Close(Echo(1)), 2, 1),
        (Kind::Retire(Echo(solo)), 1, solo),
    ] {
        let _peer = owner.try_pair().expect("connected file");
        let ready = owner
            .ring
            .submission()
            .try_reserve(Limit::<1>::fixed::<1>())
            .expect("option");
        let options = Options {
            calls: &Cell::new(4096),
            next: option::Kind::RECV_BUFFER,
            rest: &[],
        };
        let values = [Cell::new(0)];
        Chain::submit(auth.issue((ready, Token::tuning(tune), (&values, options, Owner::SLOT))));
        owner.ring.submit().expect("publish option");
        owner
            .ring
            .try_wait(wait)
            .expect("leave tuning terminal unread");
        assert_eq!(owner.ring.refresh().expect("terminal count").get(), 1);

        let fill = capacity - width;
        let nop = Backend::nop(Token::shutdown());
        for _ in 0..fill {
            owner
                .ring
                .submission()
                .try_one()
                .expect("fill queue")
                .prepare(&nop)
                .push();
        }
        owner
            .ring
            .submission()
            .try_one()
            .expect("cancel slot")
            .cancel::<true>(Token::tuning(tune), Token::cancel_tune(tune))
            .expect("tuning cancel");
        let terminal = owner
            .ring
            .pop()
            .expect("option completion")
            .raw
            .into_parts();
        assert_eq!(terminal.token, Token::tuning(tune));
        assert!(terminal.outcome.is_zero());
        assert!(owner.retire(&kind).is_pending());
        assert_eq!(
            owner.queued(),
            fill + 1,
            "one short leaves the entire close pending"
        );
        owner.ring.submit().expect("publish cancellation");
        assert!(owner.retire(&kind).is_ready());
        assert_eq!(owner.queued(), width);
        owner.try_closed(echo, fill).expect("native close");
    }
    assert!(owner.try_stop().is_ok());
}

#[test]
fn native_wait_errors() {
    use dope_sys::ring::enter::Poll;

    use crate::common::cleanup::backend::Owner;

    let denied = Errno::try_from(libc::EPERM).expect("positive errno");
    for code in [Errno::INTERRUPTED, denied] {
        Join::scope(
            move || {
                let mut owner = Owner::try_ready().expect("wait ring");
                Filter::Wait(code)
                    .install()
                    .expect("thread-local wait filter");
                match owner.ring.try_wait(None) {
                    Ok(()) => assert_eq!(code, Errno::INTERRUPTED),
                    Err(error) => {
                        assert_eq!(code, denied);
                        assert!(matches!(error, Poll::Wait(actual) if actual.is_code(code)));
                    }
                }
                assert!(owner.try_stop().is_ok());
            },
            process::STACK,
            |join| join.finish(),
        )
        .expect("wait keeps its filtered native owner");
    }
}
