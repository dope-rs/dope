use dope::{core::platform::thread::Join, runtime::process};
use dope_uring::driver::token::Encoded;
pub mod common;

use std::{
    mem::MaybeUninit,
    os::{fd::AsFd as _, unix::net},
};

use dope_sys::{
    Errno,
    io::{Close as _, Retry as _, reactor::submit},
    ring::{
        create,
        map::{self, Unmap as _},
    },
};
use dope_uring::Backend;
use dope_uring::reactor::ring;
use dope_uring::reactor::ring::{teardown, wait};
use o3::mem::slot::raw::Vacant;

use crate::common::{
    cleanup::{
        Host,
        schedule::{Error, Failure},
    },
    ring::{Ring as _, seccomp::Filter},
    storage::Layout,
};

type Token = Encoded<Host>;
type Ring = ring::Ring<Token>;
type Waiting = wait::Waiting<Ring, Token>;
use dope_sys::ring::create::Primary;
type Resources<P> = teardown::Resources<Token, Layout, P>;
type Target = <Backend as submit::Control>::Target;
type Released = wait::Released<Token, Layout, u64>;

#[test]
fn retains_setup_primary() {
    use dope_sys::memory::Cleanup as _;

    let (reported, faults) = Failure::try_inject(|| {
        let state = match Backend::try_ring::<8, 4>(false) {
            Err(create::Error::Cleanup(state)) => Some(state),
            _ => None,
        }
        .expect("setup failure retains its backing cleanup");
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
    use dope_sys::memory;

    let ring = Host::try_ring().expect("cleanup ring setup");
    let primary = Primary::Memory(memory::Error::Length {
        element: 41,
        count: 43,
    });
    let (reported, faults) = Failure::try_inject(|| {
        let mut place = MaybeUninit::uninit();
        let state = Resources::close_ring(ring, primary, Vacant::new(&mut place)).err()?;
        Some(Failure::retry(state, primary).expect("resource retains its primary error"))
    })
    .expect("two injected unmaps");
    let actual = reported
        .expect("ring unmap failure")
        .map(|cause| match cause {
            create::Failure::Storage(map::Storage::Ring(fault)) => Ok(Failure::from(fault)),
            other => Err(other),
        });
    assert_eq!(actual, faults.map(Ok));
}

#[test]
fn retries_buffer_first() {
    use dope_sys::memory::{self, buffer::canary::raw::Storage as _};

    use dope_uring::reactor::buffers::probe::Canary;
    let ring = Host::try_ring().expect("cleanup ring setup");
    let canary = Canary::<Layout>::new().expect("mapped canary");
    let primary = Primary::Memory(memory::Error::Length {
        element: 41,
        count: 43,
    });
    let (reported, attempts) = Failure::try_inject(|| {
        let mut place = MaybeUninit::uninit();
        let state = Resources::canary(ring, primary, canary, Vacant::new(&mut place)).err()?;
        Some(Failure::retry(state, primary).expect("buffer retains its primary error"))
    })
    .expect("two failed buffer unmaps");
    let actual = reported
        .expect("buffer unmap failure")
        .map(|cause| match cause {
            create::Failure::Memory(error) => {
                Failure::try_from(error).map_err(create::Failure::Memory)
            }
            other => Err(other),
        });
    assert_eq!(actual, attempts.map(Ok));
}

#[test]
fn retains_removed_slot() {
    use dope_sys::io::reactor::submit::Target as _;
    use o3::base::num::bounded;

    let mut ring = Host::try_ring().expect("cleanup ring setup");
    ring.registry()
        .sparse_files(bounded::raw::U32::<1, { u32::MAX }>::exact::<2>())
        .expect("removal file table");
    let sockets = net::UnixStream::pair().expect("removal socket pair");
    let slot = Target::from_le([0; 3]);
    let file = ring
        .registry()
        .occupy(slot, sockets.0.as_fd())
        .expect("occupied removal slot");
    let (reported, faults) = Failure::try_inject(|| {
        let state = Released::raw(ring, file, 41).err()?;
        let mut place = MaybeUninit::uninit();
        let state = Vacant::new(&mut place).insert(state);
        Some(Failure::retry(state, (41, slot)).expect("removal retains its primary error and slot"))
    })
    .expect("two injected unmaps");
    assert_eq!(
        reported
            .expect("file removal unmap failure")
            .map(Failure::try_from),
        faults.map(Ok)
    );
}

#[test]
fn reject_keeps() {
    use dope_sys::{
        io::{
            Close as _,
            reactor::{complete::Observe, submit::Control as _},
        },
        probe,
        table::token::Codec as _,
    };

    let ring = Host::try_ring().expect("cleanup ring setup");
    let entry = Backend::nop(Token::probe(8));
    let waiting = Waiting::submit(ring, &entry, 7).expect("probe submission");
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
        matches!(stopped.cause, probe::Cause::Unexpected { probe: 7, observed: rejected } if rejected == observed)
    );
    assert!(parts.token == Token::probe(8));
    head.commit();
    assert_eq!(queue.available().get(), 0);
    assert!(ring.try_close().is_ok());
}

#[test]
fn resume_probe() {
    use dope_sys::{
        io::{Close as _, reactor::submit::Control as _},
        probe,
        table::token::Codec as _,
    };

    let mut ring = Host::try_ring().expect("cleanup ring setup");
    ring.sq()
        .try_acquire()
        .expect("foreign probe vacancy")
        .prepare(&Backend::nop(Token::probe(8)))
        .push();
    let waiting = Waiting::submit(ring, &Backend::nop(Token::probe(7)), 7)
        .expect("expected probe submission");
    let stopped = waiting.next().err().expect("foreign head is retained");
    let waiting = match stopped.state {
        probe::State::Active(waiting) => Some(waiting),
        probe::State::Idle(_) => None,
    }
    .expect("pending probe keeps its owner");
    let cause = stopped.cause;
    assert!(matches!(cause, probe::Cause::Unexpected { probe: 7, .. }));
    let mut reported = Vec::new();
    let waiting = Waiting::resume(
        probe::Stopped {
            state: waiting,
            cause,
        },
        |cause| reported.push(cause),
    )
    .map_err(|stopped| stopped.cause)
    .expect("reported head can be acknowledged");
    assert!(reported == [cause]);
    let (ring, done) = waiting.finish().expect("next probe completes");
    assert!(done.zero().is_ok());
    assert!(ring.try_close().is_ok());
}

#[test]
fn keeps_next() {
    use dope_sys::{
        io::{Close as _, reactor::submit::Control as _},
        probe,
        table::token::Codec as _,
    };

    let ring = Host::try_ring().expect("cleanup ring setup");
    let entry = Backend::nop(Token::probe(7));
    let first = Waiting::submit(ring, &entry, 7).expect("first probe submission");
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
    let distinct = Backend::nop(Token::probe(8));
    let waiting = Waiting::submit(ring, &distinct, 7).expect("distinguishable trailing entry");
    let mut reported = Vec::new();
    let waiting = Waiting::resume(
        probe::Stopped {
            state: waiting,
            cause,
        },
        |cause| reported.push(cause),
    )
    .map_err(|stopped| stopped.cause)
    .expect("a consumed check needs no acknowledgement");
    assert!(reported == [cause]);
    let (ring, done) = waiting.finish().expect("identical next head is retained");
    assert!(done.zero().is_ok());
    assert!(ring.try_close().is_ok());
}

#[test]
fn close_frees_registration() {
    for attempt in 0..128 {
        let ring = Backend::try_ring::<8, 16>(false).expect("ring fixture");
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
    Join::scope(|| {
        let ring = Backend::try_ring::<2, 4>(false).expect("ring fixture");
        let mut place = MaybeUninit::uninit();
        let ring = ring
            .try_register(Vacant::new(&mut place))
            .expect("ring registration");
        Filter::Unregister.install().expect("thread-local unregister filter");
        let unmaps = Failure::try_inject(|| {
            let (first, recovery) = ring.try_close().err()
                .map(|state| (state.failure(), state.recover()))
                .expect("unregister denied");
            assert!(
                matches!(&first, map::Storage::Unregister(error) if error.code().get() == libc::EPERM)
            );
            let (owner, cause) = recovery.into_parts();
            assert_eq!(cause, first);
            assert_eq!(owner.try_close().err().map(|state| state.failure()), Some(first));
        });
        assert!(matches!(unmaps, Err(Error::Missing([None, None]))));
    }, process::STACK, |join| join.finish())
    .expect("unregister owner remains on its filtered thread");
}

#[test]
fn mapping_retry_stays_free() {
    Join::scope(
        || {
            let ring = Backend::try_ring::<2, 4>(false).expect("ring fixture");
            let mut place = MaybeUninit::uninit();
            let ring = ring
                .try_register(Vacant::new(&mut place))
                .expect("ring registration");
            let (reported, unmaps) = Failure::try_inject(|| {
                let state = ring.try_close().err()?;
                let first = state.failure();
                let (owner, cause) = state.recover().into_parts();
                assert_eq!(cause, first);
                Filter::Unregister
                    .install()
                    .expect("thread-local unregister filter");
                let state = owner.try_close().err()?;
                let second = state.failure();
                let (owner, cause) = state.recover().into_parts();
                assert_eq!(cause, second);
                assert!(owner.try_close().is_ok(), "mapping cleanup completes");
                Some([first, second])
            })
            .expect("two mapping failures after registration release");
            assert_eq!(
                reported
                    .expect("both mapping failures")
                    .map(Failure::try_from),
                unmaps.map(Ok)
            );
        },
        process::STACK,
        |join| join.finish(),
    )
    .expect("mapping owner remains on its filtered thread");
}

#[test]
fn native_wait_errors() {
    use dope_sys::ring::enter::Poll;

    use crate::common::cleanup::backend::Inputs;

    let denied = Errno::try_from(libc::EPERM).expect("positive errno");
    for code in [Errno::INTERRUPTED, denied] {
        Join::scope(
            move || {
                assert!(matches!(
                    &Inputs::with(&mut MaybeUninit::uninit(), |owner| {
                        Filter::Wait(code)
                            .install()
                            .expect("thread-local wait filter");
                        match owner.ring().try_wait(None) {
                            Ok(()) => assert_eq!(code, Errno::INTERRUPTED),
                            Err(error) => {
                                assert_eq!(code, denied);
                                assert!(
                                    matches!(error, Poll::Wait(actual) if actual.is_code(code))
                                );
                            }
                        }
                    }),
                    Ok(())
                ));
            },
            process::STACK,
            |join| join.finish(),
        )
        .expect("wait keeps its filtered native owner");
    }
}
