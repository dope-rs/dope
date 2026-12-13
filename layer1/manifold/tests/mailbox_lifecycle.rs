pub mod common;

use crate::common::scenario::case::attempt::{
    Counted, Mail, Observe, Outcome, Pending, Settlement,
};
use dope_core::driver::{route, settings::Config};
use dope_manifold::{
    client::attempt::queue::mailbox::{Cancellation, Conflict, Domain, Error},
    timing::Throughput,
};
use dope_net::tcp;
use dope_test::{alloc::Tracker, harness::Executor, setup::support::Targets as _};
use o3::base::cell::turn::Pair;
use o3::depot::{
    arena::slab::{Vacancy, key::Parts},
    capacity::Count,
};
use std::{cell::Cell, mem, pin::pin, ptr, rc::Rc, task::Poll, time::Duration};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

const SHUTDOWN: Duration = Duration::from_secs(2);

#[test]
fn pending_drop_pins() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|core, (), seed| {
            let drops = Cell::new(0);
            let mut pair = Pair::<Mail<'_, Pending<'_, '_>, u8>>::new();
            let (access, mut sender) = pair.split();
            let source = Rc::new(Domain::try_new(Count::new(1)).expect("mailbox source"));
            let context = Pending {
                source: Rc::downgrade(&source),
                access,
                count: Counted(&drops),
            };
            let mut lease = Some(Mail::try_start(&source, context).expect("pending"));
            Observe::try_run(core, seed, &source, 1, SHUTDOWN, |receipt| {
                let owner = lease.take().expect("pending owner");
                assert!(
                    sender
                        .poll(&mut &receipt, pin!(async move { drop(owner) }))
                        .is_ready()
                );
                assert_eq!(drops.get(), 1);
                assert!(matches!(receipt.try_settle(7),
                    Err((Error::Slot(Conflict::Vacant(key)), 7)) if key == receipt.id()));
                assert!(source.try_reserve().is_ok());
            })
            .expect("pending drop");
        })
        .expect("native lifecycle");
}

#[test]
fn rejected_keeps_owner() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|core, (), seed| {
            let previous = Cell::new(0);
            let drops = Cell::new(0);
            let mut pair = Pair::<Mail<'_, (), Outcome<'_, '_>>>::new();
            let (access, mut sender) = pair.split();
            let mut access = Some(access);
            let source = Rc::new(Domain::try_new(Count::new(1)).expect("mailbox source"));
            let mut lease = Some(Mail::try_start(&source, ()).expect("pending"));
            Observe::try_run(core, seed, &source, 1, SHUTDOWN, |receipt| {
                assert!(
                    receipt
                        .try_settle(Outcome::Previous(Counted(&previous)))
                        .is_ok()
                );
                let rejected = Outcome::Rejected {
                    source: Rc::downgrade(&source),
                    access: access.take().expect("once"),
                    previous: &previous,
                    count: Counted(&drops),
                };
                let (cause, rejected) = receipt
                    .try_settle(rejected)
                    .err()
                    .expect("settled rejection");
                assert!(
                    sender
                        .poll(&mut &receipt, pin!(async move { drop(rejected) }))
                        .is_ready()
                );
                assert!(
                    matches!(cause, Error::Slot(Conflict::Settled { key, current })
                    if key == receipt.id() && current == receipt.id())
                );
                assert_eq!(drops.get(), 1);
                assert_eq!(previous.get(), 0);
                assert!(matches!(
                    lease.take().expect("settled owner").cancel(),
                    Cancellation::Settled(_)
                ));
                assert_eq!(previous.get(), 1);
                assert!(source.try_reserve().is_ok());
            })
            .expect("settled rejection");
        })
        .expect("native lifecycle");
}

#[test]
fn reclaims_forgotten() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|core, (), seed| {
            let pending = Cell::new(0);
            let context = Cell::new(0);
            let outcome = Cell::new(0);
            {
                let source = Domain::<tcp::Tcp, Counted<'_>, Counted<'_>>::try_new(Count::new(2))
                    .expect("mailbox source");
                let mut lease = Some(Mail::try_start(&source, Counted(&context)).expect("settled"));
                Observe::try_run(core, seed, &source, 1, SHUTDOWN, |receipt| {
                    assert!(receipt.try_settle(Counted(&outcome)).is_ok());
                    mem::forget(lease.take().expect("forgotten settled owner"));
                })
                .expect("forgotten outcome");
                mem::forget(Mail::try_start(&source, Counted(&pending)).expect("pending"));
                assert_eq!(pending.get(), 0);
                assert_eq!(context.get(), 1);
                assert_eq!(outcome.get(), 0);
            }
            assert_eq!(pending.get(), 1);
            assert_eq!(context.get(), 1);
            assert_eq!(outcome.get(), 1);
        })
        .expect("native lifecycle");
}

#[test]
fn ready_lease_reuse() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|core, (), seed| {
            let dref = core.driver().driver_ref();
            let wake = dref.ready().make_slot(dref.target()).expect("wake");
            let source = Domain::<tcp::Tcp, (), u8>::try_new(Count::new(1)).expect("mailbox");
            let mut first = Some(Mail::try_start(&source, ()).expect("first"));
            let mut second = None;
            Observe::try_run(core, seed, &source, 2, SHUTDOWN, |receipt| {
                if let Some(mut owner) = first.take() {
                    assert!(receipt.try_settle(1).is_ok());
                    let Poll::Ready((1, done)) = owner.poll(wake.target().into()) else {
                        unreachable!("ready")
                    };
                    done.cancel();
                    second = Some(Mail::try_start(&source, ()).expect("reuse"));
                    drop(owner);
                    assert!(matches!(
                        source.try_reserve(),
                        Err(Error::Queue(Vacancy::Full))
                    ));
                } else {
                    assert!(receipt.try_settle(2).is_ok());
                    assert!(matches!(
                        second.take().expect("second").cancel(),
                        Cancellation::Settled(2)
                    ));
                }
            })
            .expect("ready reuse");
        })
        .expect("native lifecycle");
}

#[test]
fn retains_rejected_outcome() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|core, (), seed| {
            let source =
                Domain::<tcp::Tcp, u64, Box<u64>>::try_new(Count::new(1)).expect("mailbox source");
            let mut first = Some(Mail::try_start(&source, 7).expect("first"));
            let mut held = None;
            Observe::try_run(core, seed, &source, 2, SHUTDOWN, |receipt| {
                if let Some(lease) = first.take() {
                    let key = receipt.id();
                    assert!(matches!(lease.cancel(), Cancellation::Pending));
                    let second = Mail::try_start(&source, 9).expect("next");
                    let value = Box::new(41);
                    let address = ptr::from_ref(value.as_ref());
                    let rejected = Tracker::no_alloc(|| receipt.try_settle(value));
                    let (cause, value) = rejected.err().expect("retired generation rejection");
                    let Error::Slot(Conflict::Pending {
                        key: stale,
                        current: next,
                    }) = cause
                    else {
                        unreachable!("pending")
                    };
                    assert_eq!(stale, key);
                    assert_eq!(next.index(), key.index());
                    assert_ne!(next, key);
                    let route = route::Id::fixed::<0>();
                    assert_eq!(
                        Settlement::from(cause),
                        Settlement::Pending {
                            key: (route, Parts::new(key.index().get(), key.generation())),
                            current: (route, Parts::new(next.index().get(), next.generation())),
                        }
                    );
                    assert_eq!(ptr::from_ref(value.as_ref()), address);
                    held = Some((next, second, value, address));
                    return;
                }
                let (current, lease, value, address) = held
                    .take()
                    .expect("rejected owner retained until next report");
                assert_eq!(receipt.id(), current);
                assert!(matches!(receipt.try_settle(value), Ok((9, None))));
                let Cancellation::Settled(value) = Tracker::no_alloc(|| lease.cancel()) else {
                    unreachable!("outcome")
                };
                assert_eq!(ptr::from_ref(value.as_ref()), address);
                assert_eq!(*value, 41);
            })
            .expect("retired generation");
        })
        .expect("native lifecycle");
}
