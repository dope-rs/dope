use dope::{core::platform::thread::Join, runtime::process};
pub mod common;

use std::{
    mem::MaybeUninit,
    num::NonZero,
    os::{fd::AsFd as _, unix::net},
};

use dope_sys::{
    Errno,
    io::{Close as _, Retry as _, reactor::submit},
    kernel, probe,
    ring::{
        self, Access as _, Owner as _, create,
        enter::Enter as _,
        map::{self, Unmap as _},
    },
    table::token,
};
use dope_uring::Backend;

use crate::common::{
    cleanup::{
        Host,
        schedule::{Error, Failure},
    },
    ring::{Ring as _, seccomp::Filter},
    storage::Layout,
};

type Token = <Backend as token::Source>::Token<Host>;
type Ring = <Backend as ring::Source>::Ring<Token>;
type Waiting = <Backend as probe::Source>::Waiting<Token, Ring>;
type Primary = <Backend as create::Source>::Primary;
type Recover = <Backend as probe::Source>::Cleanup<Token, Layout, u64>;
type Cleanup = <Backend as probe::Source>::Cleanup<Token, Layout, Primary>;
type Resources = <Backend as create::Source>::Resources<Token, Layout, Primary>;
type Target = <Backend as submit::Control>::Target;
type Released = <Backend as probe::Source>::Release<Token, Layout, u64>;

#[test]
fn retains_setup_primary() {
    use dope_sys::memory::Cleanup as _;

    use crate::common::ring::Ring as _;

    let mut observed = Vec::new();
    let faults = Failure::try_inject(|| {
        let error = Backend::try_ring::<8, 4>(false)
            .expect_err("completion capacity below submission capacity");
        let state = match error {
            create::Error::Cleanup(state) => Some(state),
            _ => None,
        }
        .expect("setup failure retains its backing cleanup");
        let primary = state.primary();
        assert!(
            matches!(primary, create::Cause::Setup(error) if error.code().get() == libc::EINVAL)
        );
        let first = state.failure();
        assert_eq!(state.failure().into_parts().2.code().get(), libc::ENOMEM);
        let state = state
            .try_close(|cause| observed.push(cause))
            .expect_err("second backing unmap failure");
        assert!(state.primary() == primary);
        let second = state.failure();
        assert_eq!(state.failure().into_parts().2.code().get(), libc::EAGAIN);
        assert!(
            state
                .try_close(|cause| observed.push(cause))
                .is_ok_and(|value| value == primary)
        );
        assert_eq!(observed, [first, second]);
    })
    .expect("two injected backing unmaps");
    assert_eq!(faults[0].address, faults[1].address);
    assert_eq!(faults[0].length, faults[1].length);
}

#[test]
fn retains_probe_primary() {
    use dope_sys::memory::Cleanup as _;

    let ring = Host::try_ring().expect("cleanup ring setup");
    let mut observed = Vec::new();
    let faults = Failure::try_inject(|| {
        let state = Recover::raw(ring, 41).expect_err("first probe unmap failure");
        assert_eq!(state.primary(), 41);
        let first = state.failure();
        assert!(matches!(first, probe::cleanup::Failure::Storage(_)));
        let state = state
            .try_close(|cause| observed.push(cause))
            .expect_err("second probe unmap failure");
        assert_eq!(state.primary(), 41);
        let second = state.failure();
        assert!(second != first);
        assert!(matches!(
            state.try_close(|cause| observed.push(cause)),
            Ok(41)
        ));
        assert_eq!(observed, [first, second]);
    })
    .expect("two injected unmaps");
    assert_eq!(faults[0].address, faults[1].address);
    assert_eq!(faults[0].length, faults[1].length);
    assert_eq!(
        [faults[0].code.get(), faults[1].code.get()],
        [libc::ENOMEM, libc::EAGAIN]
    );
}

#[test]
fn retains_resource_primary() {
    use dope_sys::{
        memory::{self, Cleanup as _},
        ring::create::{self, Retain as _},
    };

    let ring = Host::try_ring().expect("cleanup ring setup");
    let primary = Primary::Memory(memory::Error::Length {
        element: 41,
        count: 43,
    });
    let mut observed = Vec::new();
    let faults = Failure::try_inject(|| {
        let state = Cleanup::raw(ring, primary).expect_err("first resource unmap failure");
        let state = Resources::probe(state);
        assert!(state.primary() == primary);
        let first = state.failure();
        assert!(matches!(first, create::Failure::Storage(_)));
        let state = state
            .try_close(|cause| observed.push(cause))
            .expect_err("second resource unmap failure");
        assert!(state.primary() == primary);
        let second = state.failure();
        assert!(second != first);
        assert!(
            state
                .try_close(|cause| observed.push(cause))
                .is_ok_and(|value| value == primary)
        );
        assert_eq!(observed, [first, second]);
    })
    .expect("two injected unmaps");
    assert_eq!(faults[0].address, faults[1].address);
    assert_eq!(faults[0].length, faults[1].length);
    assert_eq!(
        [faults[0].code.get(), faults[1].code.get()],
        [libc::ENOMEM, libc::EAGAIN]
    );
}

#[test]
fn open_retries_buffer_before_ring() {
    use dope_sys::{
        memory::{
            self, Cleanup as _,
            buffer::{canary::raw::Storage as _, provided},
        },
        ring::create::Retain as _,
    };

    type Canary = <Backend as provided::Source>::Canary<Layout>;
    let ring = Host::try_ring().expect("cleanup ring setup");
    let canary = Canary::new().expect("mapped canary");
    let primary = Primary::Memory(memory::Error::Length {
        element: 41,
        count: 43,
    });
    let mut reported = Vec::new();
    let attempts = Failure::try_inject(|| {
        let Err(state) = Resources::canary(ring, primary, canary) else {
            panic!("first buffer unmap succeeded");
        };
        let Err(state) = state.try_close(|cause| reported.push(cause)) else {
            panic!("second buffer unmap succeeded");
        };
        assert!(matches!(
            state.try_close(|cause| reported.push(cause)),
            Ok(value) if value == primary
        ));
    })
    .expect("two failed buffer unmaps");
    assert_eq!(
        reported,
        attempts.map(|attempt| create::Failure::Memory(memory::Error::Unmap {
            address: attempt.address,
            bytes: NonZero::new(attempt.length).expect("mapping length"),
            cause: Errno::try_from(attempt.code).expect("native errno"),
        }))
    );
}

#[test]
fn retains_removed_slot() {
    use dope_sys::{
        io::reactor::submit::Target as _,
        memory::Cleanup as _,
        probe::cleanup::Release as _,
        ring::{Access as _, register::Registry as _},
    };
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
    let mut observed = Vec::new();
    let faults = Failure::try_inject(|| {
        let state = Released::raw(ring, file, 41).expect_err("first removal unmap failure");
        assert!(state.primary() == (41, slot));
        let first = state.failure();
        let state = state
            .try_close(|cause| observed.push(cause))
            .expect_err("second removal unmap failure");
        assert!(state.primary() == (41, slot));
        let second = state.failure();
        assert!(second != first);
        assert!(
            state
                .try_close(|cause| observed.push(cause))
                .is_ok_and(|value| value == (41, slot))
        );
        assert_eq!(observed, [first, second]);
    })
    .expect("two injected unmaps");
    assert_eq!(faults[0].address, faults[1].address);
    assert_eq!(faults[0].length, faults[1].length);
    assert_eq!(
        [faults[0].code.get(), faults[1].code.get()],
        [libc::ENOMEM, libc::EAGAIN]
    );
}

#[test]
fn reject_keeps() {
    use dope_sys::{
        io::{
            Close as _,
            reactor::{
                complete::{Head as _, Inspect as _, Observe, Record},
                submit::Control as _,
            },
        },
        probe::{self, raw::Wait as _},
        ring::Complete as _,
        table::token::Codec as _,
    };

    let ring = Host::try_ring().expect("cleanup ring setup");
    let entry = Backend::nop(Token::probe(8));
    let waiting = Waiting::submit(ring, |ring| ring, &entry, 7).expect("probe submission");
    let stopped = waiting
        .finish(|ring| ring)
        .err()
        .expect("unexpected probe identity");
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
        io::{
            Close as _,
            reactor::submit::{Control as _, Queue as _, Ready as _, raw::Vacancy as _},
        },
        probe::{self, Outcome as _, raw::Wait as _},
        ring::Access as _,
        table::token::Codec as _,
    };

    let mut ring = Host::try_ring().expect("cleanup ring setup");
    ring.sq()
        .try_acquire()
        .expect("foreign probe vacancy")
        .prepare(&Backend::nop(Token::probe(8)))
        .push();
    let waiting = Waiting::submit(ring, |ring| ring, &Backend::nop(Token::probe(7)), 7)
        .expect("expected probe submission");
    let stopped = waiting
        .next(|ring| ring)
        .err()
        .expect("foreign head is retained");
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
        |ring| ring,
        |cause| reported.push(cause),
    )
    .map_err(|stopped| stopped.cause)
    .expect("reported head can be acknowledged");
    assert!(reported == [cause]);
    let (ring, done) = waiting.finish(|ring| ring).expect("next probe completes");
    assert!(done.zero().is_ok());
    assert!(ring.try_close().is_ok());
}

#[test]
fn keeps_next() {
    use dope_sys::{
        io::{Close as _, reactor::submit::Control as _},
        probe::{self, Outcome as _, raw::Wait as _},
        ring::{Access as _, enter::Enter as _},
        table::token::Codec as _,
    };

    let ring = Host::try_ring().expect("cleanup ring setup");
    let entry = Backend::nop(Token::probe(7));
    let first = Waiting::submit(ring, |ring| ring, &entry, 7).expect("first probe submission");
    let (ring, done) = first
        .finish(|ring| ring)
        .expect("first completion consumed");
    let cause = probe::Cause::Check(
        done.canceled()
            .expect_err("the consumed NOP completion is not a cancellation"),
    );
    let waiting = Waiting::submit(ring, |ring| ring, &entry, 7).expect("second probe submission");
    let waiting = unsafe { waiting.inspect(|ring| ring.enter().try_wait(None)) }
        .map_err(|stopped| stopped.cause)
        .expect("second completion is published without consuming its head");
    let mut reported = Vec::new();
    let waiting = Waiting::resume(
        probe::Stopped {
            state: waiting,
            cause,
        },
        |ring| ring,
        |cause| reported.push(cause),
    )
    .map_err(|stopped| stopped.cause)
    .expect("a consumed check needs no acknowledgement");
    assert!(reported == [cause]);
    let (ring, done) = waiting
        .finish(|ring| ring)
        .expect("identical next head is retained");
    assert!(done.zero().is_ok());
    assert!(ring.try_close().is_ok());
}

#[test]
fn close_frees_registration() {
    for attempt in 0..128 {
        let ring = Backend::try_ring::<8, 16>(false).expect("ring fixture");
        let mut ring = ring.try_register().expect("ring registration");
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
        let ring = ring.try_register().expect("ring registration");
        Filter::Unregister.install().expect("thread-local unregister filter");
        let unmaps = Failure::try_inject(|| {
            let state = ring.try_close().expect_err("unregister denied");
            let first = state.failure();
            assert!(
                matches!(&first, map::Storage::Unregister(error) if error.code().get() == libc::EPERM)
            );
            let (owner, cause) = state.recover().into_parts();
            assert_eq!(cause, first);
            let state = owner.try_close().expect_err("unregister retry denied");
            assert_eq!(state.failure(), first);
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
            let ring = ring.try_register().expect("ring registration");
            let mut observed = Vec::new();
            let unmaps = Failure::try_inject(|| {
                let state = ring.try_close().expect_err("first mapping failure");
                let first = state.failure();
                let (owner, cause) = state.recover().into_parts();
                assert_eq!(cause, first);
                observed.push(first);
                Filter::Unregister
                    .install()
                    .expect("thread-local unregister filter");
                let state = owner.try_close().expect_err("second mapping failure");
                let second = state.failure();
                let (owner, cause) = state.recover().into_parts();
                assert_eq!(cause, second);
                observed.push(second);
                assert!(owner.try_close().is_ok(), "mapping cleanup completes");
            })
            .expect("two mapping failures after registration release");
            for (failure, unmap) in observed.into_iter().zip(unmaps) {
                let error = Errno::try_from(unmap.code).expect("fixture errno");
                assert_eq!(
                    failure,
                    map::Storage::Ring(map::Failure::new(
                        unmap.address,
                        NonZero::new(unmap.length).expect("mapping length"),
                        kernel::Errno::from(error),
                    )),
                );
            }
        },
        process::STACK,
        |join| join.finish(),
    )
    .expect("mapping owner remains on its filtered thread");
}

#[test]
fn native_wait_errors() {
    use dope_sys::{
        engine::ring::Backend as _,
        ring::{enter::Poll, ready::Ready as _},
    };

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
