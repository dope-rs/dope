use crate::common;

use o3::base::num::Epoch;
use o3::mem::slot;
use rustls::{ClientConnection, ServerConnection, pki_types::ServerName};
use std::{mem::MaybeUninit, num::NonZero, sync::Arc};

use dope::core::driver::{
    receive::credit::{self, Take, Wake},
    route::{KeyTag, indices::SlotIndex, table::conn::Capacity},
    schedule, settings,
};
use dope::manifold::network::wire::domain::{Allocate as _, Bootstrap as _};
use dope::manifold::network::wire::open::{self, Runtime as _};
use dope::manifold::network::wire::receive::{
    mode::Enabled,
    reserve::{Kind as _, Outcome, Registration as _, Resources as _, Wait as _},
};
use dope::manifold::network::wire::send::{Availability, Store as _};
use dope_test::{alloc::Tracker, harness::Executor};
use dope_tls::{
    config::keys::Identity,
    tls::{
        Tls,
        endpoint::{self, layout::Staged},
        output::sealed::Storage,
    },
};


fn client() -> endpoint::Config<ClientConnection> {
    endpoint::Config::from((
        Arc::new(Identity::client([9; 32]).expect("client policy")),
        ServerName::try_from("example.com").expect("server name"),
    ))
}

fn release(send: Storage<'_>) -> Availability {
    Storage::release(slot::Vacant::new(&mut MaybeUninit::uninit()).insert(send))
}

#[test]
fn reuses_hello() -> Result<(), dope_tls::Error> {
    let limits = common::limits::<1>();
    let slots = Tls::try_storage(limits.connections).expect("session storage");
    let mut run = Tls::<ClientConnection>::try_runtime::<KeyTag<0>>(limits, client().bind(&slots))
        .expect("endpoint runtime");

    let (mut wire, mut send) = run
        .try_open()
        .map_err(open::Error::into_cause)?
        .expect("first open");
    let hello = send.view().into_prefix().as_slice().to_vec();
    assert!(!hello.is_empty());
    let (full, activity) = Tracker::counts(|| run.try_open());
    assert!(matches!(full, Ok(None)));
    assert_eq!(activity, [0, 0]);
    assert_eq!(send.view().into_prefix().as_slice(), hello);
    for _ in 0..2 {
        run.retry(wire, send);
        (wire, send) = run
            .try_open()
            .map_err(open::Error::into_cause)?
            .expect("retry");
        assert_eq!(send.view().into_prefix().as_slice(), hello);
    }
    let Outcome::Ready(txn) = Tls::<ClientConnection>::reserve::<KeyTag<0>, Enabled>(
        &mut wire,
        Some(&mut send),
        &mut run,
    ) else {
        panic!("reuse queued client hello");
    };
    drop(txn);
    assert_eq!(send.view().into_prefix().as_slice(), hello);
    assert!(matches!(run.try_open(), Ok(None)));
    drop((wire, send));
    assert!(run.try_open().map_err(open::Error::into_cause)?.is_some());
    Ok(())
}

#[test]
fn loan_limits() {
    let mut empty = Storage::default();
    assert!(empty.output().is_none());
    assert!(matches!(release(empty), Availability::Unchanged));
    let limits = common::limits::<2>();
    let slots = Tls::try_storage(limits.connections).expect("session storage");
    let mut config = client();
    config.send = NonZero::<usize>::MIN;
    let mut run = Tls::<ClientConnection>::try_runtime::<KeyTag<0>>(limits, config.bind(&slots))
        .expect("endpoint runtime");
    let (first, send) = run
        .try_open()
        .unwrap_or_default()
        .expect("first client open");
    assert!(!send.view().len().is_zero());
    assert!(matches!(run.try_open(), Ok(None)));
    assert!(matches!(release(send), Availability::Released));
    let second = run
        .try_open()
        .unwrap_or_default()
        .expect("send pressure must return its session admission");
    assert!(!second.1.view().len().is_zero());
    drop((first, second));
}

#[test]
fn pool_return() {
    let limits = common::limits::<2>();
    let slots = Tls::try_storage(limits.connections).expect("session storage");
    let config = Identity::from_seed(&[3; 32])
        .expect("server identity")
        .server()
        .expect("server policy");
    let mut config = endpoint::Config::from(Arc::new(config)).with_staged(Staged::fixed::<0>());
    config.send = NonZero::<usize>::MIN;
    let mut run = Tls::<ServerConnection>::try_runtime::<KeyTag<0>>(limits, config.bind(&slots))
        .expect("endpoint runtime");
    let mut opened = [(); 2].map(|()| {
        let parts = run
            .try_open()
            .unwrap_or_default()
            .expect("server connection");
        assert!(parts.1.view().len().is_zero());
        parts
    });
    assert!(matches!(run.try_open(), Ok(None)));
    for (wire, send) in &mut opened {
        assert!(matches!(
            Tls::<ServerConnection>::reserve::<KeyTag<0>, Enabled>(
                wire,
                Some(&mut *send),
                &mut run,
            ),
            Outcome::Ready(_)
        ));
        assert!(send.view().len().is_zero());
    }
    let [released, _held] = opened;
    drop(released);
    assert!(matches!(run.try_open(), Ok(Some(_))));
}

#[test]
fn cancelled_waiter() {
    Executor((), settings::Config::default())
        .try_clean::<()>(|core, (), _| {
            let (_, driver, schedule) = core.split();
            let site = driver.driver_ref();
            let active = schedule.begin();
            let work = active.turn().maint();
            let limits = common::limits::<3>();
            let slots = Tls::try_storage(limits.connections).expect("session storage");
            let mut config = client();
            config.send = NonZero::<usize>::MIN;
            let mut run =
                Tls::<ClientConnection>::try_runtime::<KeyTag<0>>(limits, config.bind(&slots))
                    .expect("endpoint runtime");
            let mut peers = [(); 2].map(|()| {
                let (wire, send) = run
                    .try_open()
                    .unwrap_or_default()
                    .expect("handshaking client");
                let space = release(send);
                Tls::<ClientConnection>::release::<KeyTag<0>>(space, &mut run);
                (wire, Storage::default())
            });
            let (_holder, send) = run
                .try_open()
                .unwrap_or_default()
                .expect("hold the only ciphertext buffer");
            assert!(!send.view().len().is_zero());

            let credits = site
                .scheduler()
                .try_storage(Capacity::fixed::<2>())
                .expect("receive credits");
            let indices = [SlotIndex::ZERO, SlotIndex::fixed::<1>()];
            let targets = indices.map(|slot| {
                site.targets::<KeyTag<0>>()
                    .bind(slot, Epoch::INITIAL)
                    .dispatch()
            });
            let ready = targets.map(|target| site.ready().make_slot(target).expect("ready slot"));
            let mut slots = credit::Slot::iter(&credits);
            let pair = [(); 2].map(|()| slots.next().expect("credit slot"));
            for ((wire, send), ((slot, target), ready)) in peers
                .iter_mut()
                .zip(pair.into_iter().zip(targets).zip(&ready))
            {
                let blocked = match Tls::<ClientConnection>::reserve::<KeyTag<0>, Enabled>(
                    wire,
                    Some(&mut *send),
                    &mut run,
                ) {
                    Outcome::Blocked(blocked) => Some(blocked),
                    _ => None,
                }
                .expect("both handshakes wait for the shared send buffer");
                let pending = slot.arm(target, ready.target()).expect("idle credit");
                blocked
                    .0
                    .register(pending)
                    .expect("handshake waiter")
                    .commit();
            }

            let before = work.remaining();
            assert!(run.retry_ready(work).is_continue());
            assert_eq!(
                work.remaining(),
                before,
                "occupied send capacity must not spin"
            );
            let space = release(send);
            assert!(matches!(space, Availability::Released));
            Tls::<ClientConnection>::release::<KeyTag<0>>(space, &mut run);
            assert!(matches!(pair[0].take(), Take::Ready(Wake::Retry)));
            Tls::<ClientConnection>::resources::<KeyTag<0>>(&mut run)
                .expect("TLS waiters")
                .cancel(credit::Id::new(targets[0]));
            let [first, (mut wire, mut send)] = peers;
            drop(first);

            {
                let _share = work.share::<{ schedule::LIMIT }>();
                assert!(work.permit().is_some());
                assert!(run.retry_ready(work).is_break());
            }
            let before = work.remaining();
            assert!(run.retry_ready(work).is_continue());
            assert_eq!(work.remaining(), before - 1);
            assert!(matches!(pair[1].take(), Take::Ready(Wake::Retry)));
            assert!(matches!(
                Tls::<ClientConnection>::reserve::<KeyTag<0>, Enabled>(
                    &mut wire,
                    Some(&mut send),
                    &mut run,
                ),
                Outcome::Ready(_)
            ));
        })
        .expect("driver lifecycle");
}
