use {
    crate::common::{
        manifold::root::Until,
        oneshot::{Failure, Fixture},
    },
    dope_core::{
        Errno,
        dope_sys::io::{reactor::event::Reclaimed, socket::Create},
        driver::{
            result::SubmitCause,
            route::{
                KeyTag, Tag,
                indices::{Edge, SlotIndex},
                table::conn,
            },
            settings,
        },
        executor::{
            drive,
            root::Runner as _,
            session::{self, PROPAGATE},
        },
        io::socket::{self, option},
    },
    dope_manifold::{
        network::conn::oneshot::{self, Busy, Progress, Rejection},
        timing::Throughput,
    },
    dope_test::{harness::Executor, reclaim::Reports},
    o3::{base::time::Positive, buffer::storage::Shared, mem::slot},
    std::{cell::Cell, mem::MaybeUninit, net::SocketAddr, ptr, time::Duration},
};

pub mod common;

type Route = KeyTag<23>;

#[test]
/// Linux-only pending creation; kqueue creates sockets synchronously.
fn retries_creation_cancel() {
    use std::env::consts;

    if consts::OS != "linux" {
        return;
    }
    let config = settings::Config::default()
        .with_queues(settings::QueueLayout::fixed::<64, 128>())
        .with_files(settings::FileSlots::fixed::<0, 129>());
    let base = Edge::from(conn::Capacity::fixed::<1>());
    let mut reports = Reports::new(config, [Route::ROUTE]);
    let mut count = 0;
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let (_, driver, _) = core.split();
            let Fixture { held, mut pool } =
                Fixture::try_new::<128>(driver.context(), config.file_slots().outbound())
                    .expect("oneshot pool");
            let window = Positive::from_secs::<1>();
            let until = driver.driver_ref().clock().now().clamp_add(window);
            for index in 0_u16..128 {
                let mut request = MaybeUninit::uninit();
                let request = slot::Vacant::new(&mut request).insert(oneshot::Request {
                    address: socket::Inet::from(&SocketAddr::from(([127, 0, 0, 1], 32123))),
                    options: option::Set::EMPTY,
                    authority: index,
                    payload: Shared::try_copy(b"cancel").expect("cancel payload"),
                    connect_deadline: until,
                    send_window: window,
                });
                match pool.try_send(&held, SlotIndex::from(index), request, driver.context()) {
                    Ok(()) => count += 1,
                    Err((_, Rejection::Busy(Busy::Submit(error)))) => {
                        assert_eq!(error.cause(), SubmitCause::Full);
                        break;
                    }
                    _ => panic!("unexpected creation rejection"),
                }
            }
            assert!(count > 0 && count < 128, "submission queue saturated");
            assert!(matches!(
                pool.try_cancel(SlotIndex::ZERO, &mut *driver),
                Ok(Progress::Complete {
                    authority: 0,
                    result: Err(oneshot::Error::Cancelled)
                })
            ));
            assert!(pool.has_retries());
            {
                // SAFETY: this scope retains the original pool through native quiescence.
                // Only creation and cancellation are submitted; no address or payload is lent.
                let mut io = unsafe { oneshot::raw::Io::new(&mut pool, &mut *driver) };
                assert!(matches!(io.retry_one(), Err(error) if error.cause() == SubmitCause::Full));
            }
            assert!(pool.has_retries(), "full cancellation remains queued");
            let mut released = 0;
            assert!(matches!(
                PROPAGATE.run(
                    core,
                    common::oneshot::Owner {
                        pool: &mut pool,
                        released: &mut released
                    },
                    Duration::ZERO,
                    |_| (),
                ),
                Err(session::Error::Quiesce {
                    drive: drive::Error::QuiescenceTimeout,
                    ..
                })
            ));
            assert_eq!(
                released,
                count - 1,
                "cancelled authority returned exactly once"
            );
        })
        .expect("native lifecycle");
    let events = reports.into_events().expect("reclaimed creations");
    assert_eq!(events.len(), count);
    for event in events {
        assert!(
            matches!(&event,
                Reclaimed::Socket {
                    slot,
                    result,
                    close: None,
                    ..
                } if slot.route() == Route::ROUTE
                    && base.offset(SlotIndex::from(*slot))
                        .is_some_and(|local| (local.index().get() as usize) < count)
                    && (result.is_ok()
                        || result == &Err(Create::socket(Errno::CANCELED)))
            ),
            "unexpected reclaimed operation: {event:?}"
        );
    }
}

#[test]
fn oneshot_option_failure() {
    let interval = option::Period::try_from(Duration::from_secs(i32::MAX as u64))
        .expect("ABI-representable period");
    let options = option::Set::new(None, None, None, None, None, Some(interval), None);
    let config = settings::Config::default()
        .with_queues(settings::QueueLayout::fixed::<64, 128>())
        .with_files(settings::FileSlots::fixed::<0, 2>());
    let mut reports = Reports::new(config, [Route::ROUTE]);
    let observed = Cell::new(None);
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let driver = core.driver();
            let Fixture { held, mut pool } =
                Fixture::try_new::<1>(driver, config.file_slots().outbound())
                    .expect("oneshot pool");
            let window = Positive::from_secs::<5>();
            let until = driver.driver_ref().clock().now().clamp_add(window);
            let mut request = MaybeUninit::uninit();
            let request = slot::Vacant::new(&mut request).insert(oneshot::Request {
                address: socket::Inet::from(&SocketAddr::from(([127, 0, 0, 1], 0))),
                options,
                authority: (),
                payload: Shared::try_copy(b"option").expect("payload"),
                connect_deadline: until,
                send_window: window,
            });
            assert!(
                pool.try_send(&held, SlotIndex::ZERO, request, driver)
                    .is_ok(),
                "oneshot operation must be admitted before testing option rejection"
            );
            let result = PROPAGATE.run(
                core,
                Failure {
                    pool: &mut pool,
                    observed: &observed,
                },
                (),
                |app| app.run_turns(Duration::from_secs(5), Until(|| observed.get().is_some())),
            );
            assert!(
                matches!(result, Ok(Ok(()))),
                "socket establishment completed"
            );
        })
        .expect("native lifecycle");
    let events = reports.events().expect("reclaimed operations");
    assert!(events.is_empty(), "unexpected reclamation: {events:?}");
    assert!(matches!(
        observed.get(),
        Some(Err(oneshot::Error::Option(Errno::INVALID_ARGUMENT)))
    ));
}

#[test]
fn oneshot_rejects_outside() {
    Executor((), settings::Config::for_profile::<Throughput>())
        .try_clean::<()>(|core, (), _| {
            let (_, driver, _) = core.split();
            let cap = settings::FileSlots::fixed::<0, 1>().outbound();
            let Fixture { held, mut pool } =
                Fixture::<Box<u32>>::try_new::<1>(driver.context(), cap).expect("oneshot pool");
            let outside = SlotIndex::from(1_u16);
            let cause = cap.excludes(outside).expect("excluded local position");
            assert_eq!(pool.try_cancel(outside, &mut *driver).err(), Some(cause));
            assert!(matches!(
                pool.try_cancel(SlotIndex::ZERO, &mut *driver),
                Ok(Progress::Idle)
            ));
            let mut cursor = u32::MAX;
            assert!(pool.cancel_next(&mut cursor, &mut *driver).is_none());
            assert_eq!(cursor, u32::MAX);

            let addr = SocketAddr::from(([127, 0, 0, 1], 32123));
            let payload = Shared::try_copy(b"original-request-payload").expect("payload");
            let bytes = payload.as_ref().as_ptr();
            let owner = Box::new(73);
            let original = ptr::from_ref(&*owner);
            let window = Positive::from_secs::<7>();
            let until = driver.driver_ref().clock().now().clamp_add(window);
            let mut request = MaybeUninit::uninit();
            let request = slot::Vacant::new(&mut request).insert(oneshot::Request {
                address: socket::Inet::from(&addr),
                options: option::Set::EMPTY,
                authority: owner,
                payload,
                connect_deadline: until,
                send_window: window,
            });
            let result = pool.try_send(&held, outside, request, driver.context());
            let Err((request, Rejection::Outside(actual))) = result else {
                panic!("outside request must fail before submission");
            };
            let request = request.into_inner();
            assert_eq!(actual, cause);
            assert_eq!(ptr::from_ref(&*request.authority), original);
            assert_eq!(*request.authority, 73);
            assert_eq!(request.payload.as_ref().as_ptr(), bytes);
            assert_eq!(request.payload.as_ref(), b"original-request-payload");
            assert_eq!(
                socket::Prepared::view(&request.address).into_std().ok(),
                Some(addr)
            );
            assert_eq!(request.connect_deadline.into_raw(), until.into_raw());
            assert_eq!(request.send_window, window);
            assert!(!pool.has_io());
            assert!(pool.earliest().is_none());
        })
        .expect("native lifecycle");
}
