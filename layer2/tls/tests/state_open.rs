use o3::base::num::Epoch;
use o3::mem::slot;
use rustls::{ClientConnection, ServerConnection, pki_types::ServerName};
use std::{mem::MaybeUninit, num::NonZero, sync::Arc};

use dope::core::driver::{
    receive::credit::{self, Take, Wake},
    route::{KeyTag, indices::SlotIndex, table::conn::Capacity},
    schedule, settings,
};
use dope::manifold::network::wire::domain::{Bootstrap as _, Limits};
use dope::manifold::network::wire::open::Runtime as _;
use dope::manifold::network::wire::receive::{
    mode::Enabled,
    reserve::{Kind as _, Outcome, Registration as _, Resources as _, Wait as _},
};
use dope::manifold::network::wire::send::{Availability, Store as _};
use dope_test::harness::Executor;
use dope_tls::{
    config::keys::Identity,
    tls::{
        Tls,
        endpoint::{self, layout::Staged},
        output::sealed::Storage,
    },
};

#[test]
fn reuses_hello() {
    let slots = endpoint::Sessions::<ClientConnection>::try_new(1).expect("session storage");
    let config = endpoint::Config::from((
        Arc::new(Identity::client([9; 32]).expect("client policy")),
        ServerName::try_from("example.com").expect("server name"),
    ));
    let mut run = Tls::<ClientConnection>::try_runtime::<KeyTag<0>>(
        Limits::fixed::<1, 0, 0, { 64 * 1024 }>(),
        config.bind(&slots),
    )
    .expect("endpoint runtime");

    let (wire, send) = run
        .try_open()
        .unwrap_or_default()
        .expect("initial client open");
    let hello = send.view().as_slice().to_vec();
    run.retry(wire, send);
    assert!(!hello.is_empty());
    assert!(match run.try_open() {
        Ok(Some((wire, send))) => {
            assert_eq!(send.view().as_slice(), hello);
            run.retry(wire, send);
            true
        }
        Ok(None) | Err(_) => false,
    });
    let (mut wire, mut send) = run
        .try_open()
        .unwrap_or_default()
        .expect("reuse admitted connection");
    assert!(
        <Tls<ClientConnection> as dope::manifold::network::wire::Spec>::protocol::<KeyTag<0>>(
            &wire
        )
        .is_pending()
    );
    let txn = match Tls::<ClientConnection>::reserve::<KeyTag<0>, Enabled>(
        &mut wire,
        Some(&mut send),
        &mut run,
    ) {
        Outcome::Ready(txn) => Some(txn),
        _ => None,
    }
    .expect("reuse queued client hello");
    drop(txn);
    assert_eq!(send.view().as_slice(), hello);
    assert!(matches!(run.try_open(), Ok(None)));
    drop((wire, send));
    assert!(matches!(run.try_open(), Ok(Some(_))));
}

#[test]
fn loan_limits() {
    let slots = endpoint::Sessions::<ClientConnection>::try_new(2).expect("session storage");
    let config = endpoint::Config::from((
        Arc::new(Identity::client([9; 32]).expect("client policy")),
        ServerName::try_from("example.com").expect("server name"),
    ))
    .with_send(NonZero::<usize>::MIN);
    let mut run = Tls::<ClientConnection>::try_runtime::<KeyTag<0>>(
        Limits::fixed::<2, 0, 0, { 64 * 1024 }>(),
        config.bind(&slots),
    )
    .expect("endpoint runtime");
    let (first, send) = run
        .try_open()
        .unwrap_or_default()
        .expect("first client open");
    assert!(!send.view().as_slice().is_empty());
    assert!(matches!(run.try_open(), Ok(None)));
    assert!(matches!(
        Storage::release(slot::raw::Vacant::new(&mut MaybeUninit::uninit()).insert(send)),
        Availability::Released
    ));
    let second = run
        .try_open()
        .unwrap_or_default()
        .expect("send pressure must return its session admission");
    assert!(!second.1.view().as_slice().is_empty());
    drop((first, second));
}

#[test]
fn pool_return() {
    let slots = endpoint::Sessions::try_new(2).expect("session storage");
    let config = Identity::from_seed(&[3; 32])
        .expect("server identity")
        .server()
        .expect("server policy");
    let mut run = Tls::<ServerConnection>::try_runtime::<KeyTag<0>>(
        Limits::fixed::<2, 0, 0, { 64 * 1024 }>(),
        endpoint::Config::from(Arc::new(config))
            .with_staged(Staged::fixed::<0>())
            .with_send(NonZero::<usize>::MIN)
            .bind(&slots),
    )
    .expect("endpoint runtime");
    let mut opened = [(); 2].map(|()| {
        let parts = run
            .try_open()
            .unwrap_or_default()
            .expect("server connection");
        assert!(parts.1.view().as_slice().is_empty());
        parts
    });
    assert!(matches!(run.try_open(), Ok(None)));
    for complete in [true, false] {
        for (wire, send) in &mut opened {
            let txn = match Tls::<ServerConnection>::reserve::<KeyTag<0>, Enabled>(
                wire,
                Some(&mut *send),
                &mut run,
            ) {
                Outcome::Ready(txn) => Some(txn),
                _ => None,
            }
            .expect("previous reservation must release both pool loans");
            if complete {
                txn.complete();
            } else {
                drop(txn);
            }
            assert!(send.view().as_slice().is_empty());
        }
    }
    let [released, _held] = opened;
    drop(released);
    assert!(matches!(run.try_open(), Ok(Some(_))));
}

#[test]
fn cancelled_waiter() {
    Executor((), settings::Config::default())
        .try_clean(|core| {
            let (_, driver, schedule) = core.split();
            let site = driver.driver_ref();
            let active = schedule.begin();
            let work = active.turn().maint();
            let slots =
                endpoint::Sessions::<ClientConnection>::try_new(3).expect("session storage");
            let config = endpoint::Config::from((
                Arc::new(Identity::client([9; 32]).expect("client policy")),
                ServerName::try_from("example.com").expect("server name"),
            ))
            .with_send(NonZero::<usize>::MIN);
            let mut run = Tls::<ClientConnection>::try_runtime::<KeyTag<0>>(
                Limits::fixed::<3, 0, 0, { 64 * 1024 }>(),
                config.bind(&slots),
            )
            .expect("endpoint runtime");
            let mut peers = [(); 2].map(|()| {
                let (wire, send) = run
                    .try_open()
                    .unwrap_or_default()
                    .expect("handshaking client");
                let space = Storage::release(
                    slot::raw::Vacant::new(&mut MaybeUninit::uninit()).insert(send),
                );
                Tls::<ClientConnection>::release::<KeyTag<0>>(space, &mut run);
                (wire, Storage::default())
            });
            let (_holder, send) = run
                .try_open()
                .unwrap_or_default()
                .expect("hold the only ciphertext buffer");
            assert!(!send.view().as_slice().is_empty());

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
            for ((wire, send), ((slot, target), ready)) in peers
                .iter_mut()
                .zip(indices.into_iter().zip(targets).zip(&ready))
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
                let pending = credits
                    .get(slot)
                    .expect("credit slot")
                    .control()
                    .arm(target, ready.target())
                    .expect("idle credit");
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
            assert!(matches!(
                Storage::release(slot::raw::Vacant::new(&mut MaybeUninit::uninit()).insert(send)),
                Availability::Released
            ));
            Tls::<ClientConnection>::release::<KeyTag<0>>(Availability::Released, &mut run);
            assert!(matches!(
                credits.get(SlotIndex::ZERO).expect("first credit").take(),
                Take::Ready(Wake::Retry)
            ));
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
            assert!(matches!(
                credits
                    .get(SlotIndex::fixed::<1>())
                    .expect("second credit")
                    .take(),
                Take::Ready(Wake::Retry)
            ));
            let txn = match Tls::<ClientConnection>::reserve::<KeyTag<0>, Enabled>(
                &mut wire,
                Some(&mut send),
                &mut run,
            ) {
                Outcome::Ready(txn) => Some(txn),
                _ => None,
            }
            .expect("second handshake acquires the released send buffer");
            txn.complete();
        })
        .expect("driver lifecycle");
}
