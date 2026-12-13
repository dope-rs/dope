pub mod common;

use common::{
    cleanup::schedule::Failure,
    retire::{Payload, Receive},
    ring::seccomp::Filter,
};
use dope::core::{
    Errno,
    driver::{
        life::{
            self,
            domain::{
                Error::{self, Close, Retired},
                launch::{self, Stage, Stores},
            },
        },
        result::{Refused, poll},
        retained::flight,
        route::{KeyTag, indices::SlotIndex},
        settings::{Config, Schedule},
    },
    executor::{
        self, drive,
        session::{self, PROPAGATE},
    },
    io::socket::{self, install::Install},
    platform::affinity::{Binding, Cpu},
};
use dope::runtime::process::STACK;
use dope_sys::{
    engine::shutdown::{self, Cause::File},
    thread,
};
use dope_test::{
    harness::signals::{LocalGate, Progress as _},
    reclaim::Events,
    setup::{profile, support::Targets as _},
    turn::TEST,
};
use o3::buffer::storage::provided::{
    Roots,
    raw::{Arena, Paid},
};
use std::{
    convert::Infallible,
    mem,
    net::{Ipv4Addr, UdpSocket},
    num::{NonZeroU32, NonZeroUsize},
};

const CONFIG: Config = Config::for_profile::<profile::Datagram<2, 8>>();

fn retired<T>(result: Result<T, Error<Infallible, T, (), life::Failure>>) -> (T, life::Failure) {
    match result {
        Err(Retired {
            result: Ok(value),
            failure,
        }) => (value, failure),
        _ => panic!("lost retirement"),
    }
}

fn worker<'a>(
    cpu: Cpu,
    deny: Option<bool>,
    owner: Payload<'a>,
    stage: Stage<'_, '_, Arena<Payload<'a>>, Events>,
) -> usize {
    let _bound = Binding::bind(cpu).expect("worker affinity");
    let Roots(root) = stage.roots;
    let issuer = stage.issuer;
    let budget = stage.domain.try_budget(8, stage.seed).expect("budget");
    let held = root
        .vacant()
        .expect("vacant")
        .try_insert(owner, 8)
        .map_err(|error| error.discard())
        .expect("retained payload")
        .bill::<Paid<_>>()
        .into_shared()
        .try_account(budget)
        .expect("account");
    let core = issuer.active().expect("new issuer");
    let driver = core.driver();
    let local = (Ipv4Addr::LOCALHOST, 0);
    let (socket, address) = Install::bind_udp(
        driver,
        local.into(),
        socket::Config::<false>::for_datagram(None),
    )
    .expect("bind");
    let target = socket.driver().tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
    let need = flight::Need::<KeyTag<1>>::new(flight::Capacity::fixed::<1>());
    let slots = driver.storage().try_flights(need).expect("flight").slots();
    drop(slots.recv(driver, &socket, target).expect("receive"));
    if let Some(enter) = deny {
        let (_, life, schedule) = core.split();
        assert!(matches!(
            life.commit(schedule.begin().reactor()),
            Ok(poll::Commit::Drained)
        ));
        assert!(core.try_boot().is_err(), "receive is pending");
        let pin = held.as_ref().as_ptr();
        Filter::Controls { enter }.install().expect("deny controls");
        if enter {
            let failure = issuer.quiesce().err().expect("retirement refused");
            assert_eq!(issuer.active().err(), Some(failure));
        }
        assert_eq!(held.as_ref().as_ptr(), pin);
        assert_eq!(held.as_ref(), b"retained");
        mem::forget(held);
        assert!(root.vacant().is_none());
        return budget.resident();
    }
    mem::forget(held);
    let peer = UdpSocket::bind(local).expect("peer");
    let hits = LocalGate::new();
    let gate = hits.handle();
    PROPAGATE
        .run(core, Receive(gate, target.operation()), (), |app| {
            assert_eq!(peer.send_to(b"typed", address).expect("send"), 5);
            TEST.try_wait(app, &gate, 1).expect("receive on successor");
        })
        .expect("successor session");
    gate.hits() as usize
}

#[test]
fn denied_retirement_joins() {
    let cpu = Cpu::current().expect("affinity").next_back().expect("cpu");
    let denied = Errno::try_from(libc::EPERM).expect("errno");
    for (enter, expected) in [
        (false, poll::Cause::Cancel(denied)),
        (true, poll::Cause::Submit(denied)),
    ] {
        let mut first = 0;
        let mut next = 0;
        {
            let mut stores = Stores::try_new(NonZeroU32::MIN).expect("payload slot");
            let mut launch = |input, deny| {
                stores.launch::<_, Events>(STACK, CONFIG, input, move |input, start| {
                    let stage = start.unwrap_or_else(|error| panic!("{:?}", error.kind()));
                    worker(cpu, deny, input, stage)
                })
            };
            let payload = Payload(*b"retained", &mut first);
            let (outcome, release) = if enter {
                let ((outcome, failures), unmaps) = Failure::try_inject(|| {
                    let Ok(Err(Close(owner))) = launch(payload, Some(enter)) else {
                        panic!("first unmap");
                    };
                    let first = owner.failure();
                    let retired = owner.retired().expect("retirement refused");
                    assert_eq!(retired.release, Some(first));
                    assert_eq!(owner.result(), &Ok(8));
                    let Err(Close(owner)) = owner.try_close() else {
                        panic!("second unmap");
                    };
                    assert_eq!(owner.retired(), Some(retired));
                    let failures = [first, owner.failure()];
                    (owner.try_close(), failures)
                })
                .expect("two failed unmaps");
                let observed = failures.map(|cause| {
                    let shutdown::Failure::Backend(mapping) = cause else {
                        panic!("ring mapping");
                    };
                    Failure::try_from(mapping).expect("retained extent")
                });
                assert_eq!(observed, unmaps);
                (outcome, Some(failures[0]))
            } else {
                (launch(payload, Some(enter)).expect("launch"), None)
            };
            let (bytes, failure) = retired(outcome);
            assert_eq!(bytes, 8);
            assert_eq!(failure.cause, File(expected));
            assert_eq!(failure.release, release);
            let input = Payload(*b"replaced", &mut next);
            assert!(matches!(launch(input, None), Ok(Ok(1))));
        }
        assert_eq!((first, next), (1, 1));
    }
}

#[test]
fn empty_cancel_output() {
    let mut drops = 0;
    {
        let output = Payload(*b"returned", &mut drops);
        let joined = Stores::empty()
            .launch::<_, Events>(STACK, CONFIG, (), move |(), start| {
                let stage = start.unwrap_or_else(|error| panic!("{:?}", error.kind()));
                let core = stage.issuer.active().expect("new issuer");
                assert!(core.try_boot().is_ok(), "no pending flights");
                Filter::Cancel.install().expect("deny sync cancel");
                output
            })
            .expect("launch");
        let (owner, failure) = retired(joined);
        let denied = Errno::try_from(libc::EPERM).expect("errno");
        assert_eq!(failure.cause, File(poll::Cause::Cancel(denied)));
        assert_eq!(failure.release, None);
        assert_eq!(&owner.0, b"returned");
    }
    assert_eq!(drops, 1);
}

#[test]
fn retained_without_reentry() {
    let result = Stores::empty()
        .launch::<_, Events>(STACK, CONFIG, (), |(), start| {
            let issuer = start
                .unwrap_or_else(|error| panic!("{:?}", error.kind()))
                .issuer;
            let output = issuer
                .run(|_| {
                    Filter::Controls { enter: true }
                        .install()
                        .expect("deny controls");
                    41
                })
                .err()
                .expect("session retirement");
            assert_eq!(output.output(), Some(&41));
            let failure = issuer.quiesce().err().expect("retired");
            assert_eq!(issuer.active().err(), Some(failure));
            assert!(matches!(
                issuer.run(|_| panic!("reentered")),
                Err(session::Error::Drive(drive::Error::Retired))
            ));
            let File(observed) = failure.cause else {
                panic!("{failure:?}");
            };
            observed
        })
        .expect("launch");
    let denied = Errno::try_from(libc::EPERM).expect("errno");
    let (observed, failure) = retired(result);
    assert_eq!(observed, poll::Cause::Submit(denied));
    assert_eq!(failure.cause, File(observed));
    assert_eq!(failure.release, None);
}

#[test]
fn rejects_before_install() {
    let mut drops = 0;
    {
        let mut stores = Stores::try_new(NonZeroU32::MIN).expect("slot");
        let config = Config::default().set_schedule(Schedule::fixed::<{ u32::MAX }, 1>());
        let input = Payload(*b"returned", &mut drops);
        let result =
            stores.launch::<(), Events>(NonZeroUsize::MIN, config, input, |_, _| panic!("started"));
        let Err(launch::Error::Thread {
            cause: thread::Error::Attributes(errno),
            input,
        }) = result
        else {
            panic!("attributes");
        };
        assert_eq!(errno, Errno::INVALID_ARGUMENT);
        let result = stores.launch::<_, Events>(STACK, config, input, |input, start| {
            assert!(matches!(
                start,
                Err(executor::Error::Refused(Refused::Plan(_)))
            ));
            input
        });
        let Err(launch::Error::Refused(owner)) = result else {
            panic!("installed");
        };
        assert_eq!(&owner.0, b"returned");
        drop(owner);
    }
    assert_eq!(drops, 1);
}
