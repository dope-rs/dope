use dope::runtime::process;
use dope_sys::table::token::Encoded;
use dope_sys::thread::Join;
pub mod common;

use std::{
    mem::MaybeUninit,
    os::{fd::AsFd as _, unix::net},
};

use dope_sys::probe::Probe;
use dope_sys::{
    Errno,
    engine::{Port as _, Queue as _},
    io::{Close as _, Retry as _, reactor::submit},
    memory::Receive,
    ring::{
        create,
        map::{self, Unmap as _},
    },
};
use dope_uring::Backend;
use dope_uring::reactor::ring;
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
type Ring = ring::Ring<Token>;
type Waiting = wait::Waiting<Ring>;
use dope_sys::ring::create::Primary;
type Resources<P> = teardown::Resources<Token, Receive, P>;
type Target = <Backend as submit::Control>::Target;

#[test]
fn full_table() {
    use dope::core::driver::settings::FileSlots;
    use dope_sys::io::reactor::submit::Target as _;
    use o3::base::num::bounded;

    assert_eq!(FileSlots::MAX_PER_WORKER, 1 << 20);
    let limit = FileSlots::fixed::<0, { 1 << 20 }>().capacity();
    assert!(limit.slot(FileSlots::MAX_PER_WORKER - 1).is_ok());
    assert!(limit.slot(FileSlots::MAX_PER_WORKER).is_err());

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
    use dope_sys::{
        engine::raw::Native, io::reactor::submit::Control as _, probe::Cause,
        ring::prepare::inspect::Unsupported,
    };

    for opcode in [true, false] {
        Join::scope(
            move || {
                let mut ring = Host::try_ring().expect("probe reference ring");
                let primary: <Backend as Native>::Refuse<Token, Receive> = if opcode {
                    Filter::Probe.install().expect("empty opcode probe");
                    let failure = ring.inspect().err().expect("unsupported opcode");
                    assert!(matches!(failure, Unsupported::Opcode(_)));
                    failure.into()
                } else {
                    let denied = Errno::try_from(libc::EPERM).expect("positive errno");
                    Filter::Wait(denied).install().expect("deny probe wait");
                    let probe = Probe::DirectSocket;
                    let entry = Backend::nop(probe.token::<Token>());
                    let failed = Waiting::submit(ring, &entry, probe)
                        .expect("probe vacancy")
                        .finish()
                        .err()
                        .expect("denied wait");
                    assert!(matches!(
                        failed.cause,
                        Cause::Enter { probe: Probe::DirectSocket, error } if error.is_code(denied)
                    ));
                    ring = failed.state;
                    failed.cause.into()
                };
                assert!(ring.try_close().is_ok());
                let (reported, faults) = Failure::try_inject(|| {
                    let failed = Owner::try_open().err().expect("startup blocked");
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
            Filter::Controls { enter: false }
                .install()
                .expect("deny file update");
            let failed = ring
                .registry()
                .try_remove(file)
                .err()
                .expect("removal denied");
            assert_eq!(failed.failure.code().get(), libc::EPERM);
            let (reported, faults) = Failure::try_inject(|| {
                let state =
                    wait::Released::<Token, Receive, _>::raw(ring, failed.file, failed.failure)
                        .err()?;
                let mut place = MaybeUninit::uninit();
                let state = Vacant::new(&mut place).insert(state);
                Some(
                    Failure::retry(state, (failed.failure, slot))
                        .expect("removal retains its primary error and slot"),
                )
            })
            .expect("two injected unmaps");
            assert_eq!(
                reported
                    .expect("file removal unmap failure")
                    .map(Failure::try_from),
                faults.map(Ok)
            );
        },
        process::STACK,
        |join| join.finish(),
    )
    .expect("refused removal retains the occupied slot");
}

#[test]
fn reject_keeps() {
    use dope_sys::{
        io::{
            Close as _,
            reactor::{complete::Observe, submit::Control as _},
        },
        probe,
    };

    let ring = Host::try_ring().expect("probe ring");
    let entry = Backend::nop(Probe::DirectAcceptMultishot.token::<Token>());
    let waiting =
        Waiting::submit(ring, &entry, Probe::CloseDirectAccept).expect("probe submission");
    let stopped = waiting.finish().err().expect("unexpected probe identity");
    let mut ring = stopped.state;
    let mut queue = ring.completion();
    assert_eq!(queue.available().get(), 1);
    let head = queue
        .front()
        .expect("rejected completion remains owned by the queue");
    let parts = head.parts();
    let observed =
        <Backend as Observe<Token>>::Observation::new(parts.token, parts.outcome, parts.flags);
    assert!(
        matches!(stopped.cause, probe::Cause::Unexpected { probe: Probe::CloseDirectAccept, observed: rejected } if rejected == observed)
    );
    assert!(parts.token == Probe::DirectAcceptMultishot.token::<Token>());
    head.commit();
    assert_eq!(queue.available().get(), 0);
    assert!(ring.try_close().is_ok());
}

#[test]
fn resume_probe() {
    use dope_sys::{
        io::{Close as _, reactor::submit::Control as _},
        probe,
    };

    let mut ring = Host::try_ring().expect("probe ring");
    ring.sq()
        .try_acquire()
        .expect("foreign probe vacancy")
        .prepare(&Backend::nop(Probe::DirectAcceptMultishot.token::<Token>()))
        .push();
    let waiting = Waiting::submit(
        ring,
        &Backend::nop(Probe::CloseDirectAccept.token::<Token>()),
        Probe::CloseDirectAccept,
    )
    .expect("expected probe submission");
    let stopped = waiting.next().err().expect("foreign head is retained");
    let probe::State::Active(waiting) = stopped.state else {
        panic!("lost pending owner");
    };
    let cause = stopped.cause;
    let probe::Cause::Unexpected {
        probe: Probe::CloseDirectAccept,
        mut observed,
    } = cause
    else {
        unreachable!("foreign")
    };
    observed.token = Probe::CloseDirectAccept.token::<Token>();
    let stale = probe::Cause::Unexpected {
        probe: Probe::CloseDirectAccept,
        observed,
    };
    let stopped = Waiting::resume(probe::Stopped {
        state: waiting,
        cause: stale,
    })
    .err()
    .expect("stale acknowledgement retains the actual head");
    assert_eq!(stopped.cause, cause);
    let waiting = Waiting::resume(stopped)
        .map_err(|stopped| stopped.cause)
        .expect("reported head can be acknowledged");
    let (ring, done) = waiting.finish().expect("next probe completes");
    assert!(done.zero().is_ok());
    assert!(ring.try_close().is_ok());
}

#[test]
fn keeps_next() {
    use dope_sys::{
        io::{Close as _, reactor::submit::Control as _},
        probe,
    };

    let ring = Host::try_ring().expect("probe ring");
    let entry = Backend::nop(Probe::CloseDirectAccept.token::<Token>());
    let first =
        Waiting::submit(ring, &entry, Probe::CloseDirectAccept).expect("first probe submission");
    let (mut ring, done) = first.finish().expect("first completion consumed");
    let cause = done
        .canceled()
        .err()
        .map(probe::Cause::Check)
        .expect("the consumed NOP completion is not a cancellation");
    ring.sq()
        .try_acquire()
        .expect("identical head vacancy")
        .prepare(&entry)
        .push();
    ring.enter()
        .try_wait(None)
        .expect("identical head is published");
    let distinct = Backend::nop(Probe::DirectAcceptMultishot.token::<Token>());
    let waiting = Waiting::submit(ring, &distinct, Probe::CloseDirectAccept)
        .expect("distinguishable trailing entry");
    let waiting = Waiting::resume(probe::Stopped {
        state: waiting,
        cause,
    })
    .map_err(|stopped| stopped.cause)
    .expect("a consumed check needs no acknowledgement");
    let (ring, done) = waiting.finish().expect("identical next head is retained");
    assert!(done.zero().is_ok());
    assert!(ring.try_close().is_ok());
}

#[test]
fn close_frees_registration() {
    for attempt in 0..128 {
        let ring = try_create::<u64, 8, 16>(false).expect("ring fixture");
        let mut place = MaybeUninit::uninit();
        let mut ring = ring
            .try_register(Vacant::new(&mut place))
            .expect("ring registration");
        assert!(ring.enter().try_submit().is_ok());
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
    use std::{cell::Cell, num::NonZero, time::Duration};

    use crate::common::{
        cleanup::{Echo, backend::Owner},
        options::Options,
    };
    use dope_sys::{
        engine::admit::{self, Chain},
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
        let target = NonZero::new(echo).expect("distinct tuning identity");
        let ready = owner
            .ring
            .submission()
            .try_reserve(Limit::<7>::fixed::<1>())
            .expect("option");
        let options = Options {
            calls: &Cell::new(4096),
            next: option::Kind::RECV_BUFFER,
            rest: &[],
        };
        let values = owner.tuning.vacant(1).expect("vacant tuning slot").begin(
            target,
            NonZero::<u32>::MIN,
            None,
        );
        Chain::submit(auth.issue((ready, Token::tuning(tune), (values, options, Owner::SLOT))));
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
        for _ in 0..2 {
            assert!(owner.retire(&kind).is_pending());
            assert_eq!(
                owner.queued(),
                fill + 1,
                "one cancellation before the terminal"
            );
        }
        let terminal = owner
            .ring
            .pop()
            .expect("option completion")
            .raw
            .into_parts();
        assert_eq!(terminal.token, Token::tuning(tune));
        assert!(terminal.outcome.is_zero());
        let occupied = owner.bind().expect("retained tuning");
        assert_eq!(occupied.target(), target);
        occupied.clear();
        assert!(owner.retire(&kind).is_pending());
        assert_eq!(
            owner.queued(),
            fill + 1,
            "one short leaves the entire close pending"
        );
        owner.ring.submit().expect("publish cancellation");
        assert!(owner.retire(&kind).is_ready());
        assert_eq!(owner.queued(), width);
        owner.try_closed(echo, fill, 1).expect("native close");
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
