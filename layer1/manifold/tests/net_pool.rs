use {
    crate::common::{manifold::root::Until, oneshot::Failure},
    dope_core::{
        dope_sys::io::reactor::event::Reclaimed,
        driver::{
            route::{KeyTag, Tag, table::conn},
            settings,
        },
        executor::{Build as _, session::Session},
        io::{fd::outbound::Reserved, socket::option},
    },
    dope_test::reclaim::{Events, Reports},
    o3::{buffer::storage::Shared, mem::slot},
    std::{cell::Cell, mem::MaybeUninit, net::SocketAddr, ptr, time::Duration},
};

pub mod common;

type Route = KeyTag<23>;

#[test]
/// Linux-only pending creation; kqueue creates sockets synchronously.
fn retries_creation_cancel() {
    use std::env::consts;

    use dope_core::executor::{drive, session};
    use dope_core::{
        driver::{
            result::SubmitCause,
            route::indices::{Edge, SlotIndex},
        },
        io::socket,
    };
    use dope_manifold::network::conn::oneshot;
    use dope_manifold::network::conn::oneshot::{Busy, Progress, Rejection};
    use o3::base::time::Positive;

    if consts::OS != "linux" {
        return;
    }
    let config = settings::Config::default()
        .with_queues(settings::QueueLayout::fixed::<64, 128>())
        .with_files(settings::FileSlots::fixed::<0, 129>());
    let base = Edge::from(conn::Capacity::fixed::<1>());
    let mut reports = Reports::new(config, [Route::ROUTE]);
    let mut count = 0;
    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, core| {
            let (_, driver, _) = core.split();
            let cap = conn::Capacity::fixed::<128>().into();
            let held = Reserved::<Route>::try_new(
                driver.context(),
                settings::FileSlots::fixed::<0, 129>().outbound(),
            )
            .expect("outbound reservation");
            let mut pool = oneshot::Pool::<Route, u16, socket::Inet, Shared>::prepare(
                base,
                cap,
                driver.context(),
            )
            .expect("oneshot pool");
            let window = Positive::from_secs::<1>();
            let until = driver.driver_ref().clock().now().clamp_add(window);
            for index in 0_u16..128 {
                let mut request = MaybeUninit::uninit();
                let request = slot::raw::Vacant::new(&mut request).insert(oneshot::Request {
                    address: socket::Inet::from(&SocketAddr::from(([127, 0, 0, 1], 32123))),
                    options: option::Set::EMPTY,
                    authority: index,
                    payload: Shared::try_copy(b"cancel").expect("cancel payload"),
                    connect_deadline: until,
                    send_window: window,
                });
                let result =
                    pool.try_send(&held, SlotIndex::from(index), request, driver.context());
                if matches!(result, Ok(())) {
                    count += 1;
                    continue;
                }
                let error = match result {
                    Err((_, Rejection::Busy(Busy::Submit(error)))) => Some(error),
                    _ => None,
                }
                .expect("native submission queue full");
                assert_eq!(error.cause(), SubmitCause::Full);
                break;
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
                Session::run_for(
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
        },
        |native| native.expect("native lifecycle"),
    );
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
                        || result.is_err_and(|error| {
                            error.step() == socket::CreationStep::Socket && error.errno().is_canceled()
                        }))
            ),
            "unexpected reclaimed operation: {event:?}"
        );
    }
}

#[test]
fn oneshot_option_failure() {
    use dope_core::{
        Errno,
        driver::route::indices::{Edge, SlotIndex},
        io::socket,
    };
    use dope_manifold::network::conn::oneshot;
    use o3::base::time::Positive;

    let interval = option::Period::try_from(Duration::from_secs(i32::MAX as u64))
        .expect("ABI-representable period");
    let options = option::Set::new(None, None, None, None, None, Some(interval), None);
    let config = settings::Config::default()
        .with_queues(settings::QueueLayout::fixed::<64, 128>())
        .with_files(settings::FileSlots::fixed::<0, 2>());
    let mut reports = Reports::new(config, [Route::ROUTE]);
    let observed = Cell::new(None);
    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, core| {
            let (_held, mut pool) = {
                let driver = core.driver();
                let cap = settings::FileSlots::fixed::<0, 1>().outbound();
                let held = Reserved::<Route>::try_new(
                    &*driver,
                    settings::FileSlots::fixed::<0, 2>().outbound(),
                )
                .expect("oneshot descriptor reservation");
                let mut pool = oneshot::Pool::<Route, (), socket::Inet, Shared>::prepare(
                    Edge::from(conn::Capacity::fixed::<1>()),
                    cap,
                    &mut *driver,
                )
                .expect("oneshot storage");
                let window = Positive::from_secs::<5>();
                let until = driver.driver_ref().clock().now().clamp_add(window);
                let mut request = MaybeUninit::uninit();
                let request = slot::raw::Vacant::new(&mut request).insert(oneshot::Request {
                    address: socket::Inet::from(&SocketAddr::from(([127, 0, 0, 1], 0))),
                    options,
                    authority: (),
                    payload: Shared::try_copy(b"option").expect("payload"),
                    connect_deadline: until,
                    send_window: window,
                });
                assert!(
                    matches!(
                        pool.try_send(&held, SlotIndex::ZERO, request, &mut *driver),
                        Ok(())
                    ),
                    "oneshot operation must be admitted before testing option rejection"
                );
                (held, pool)
            };
            let result = Session::run(
                core,
                Failure {
                    pool: &mut pool,
                    observed: &observed,
                },
                |app| app.drive_on(Duration::from_secs(5), Until(|| observed.get().is_some())),
            );
            assert!(
                matches!(result, Ok(Ok(()))),
                "socket establishment completed"
            );
        },
        |native| native.expect("native lifecycle"),
    );
    let events = reports.events().expect("reclaimed operations");
    assert!(events.is_empty(), "unexpected reclamation: {events:?}");
    match observed.get().expect("terminal option rejection") {
        Err(oneshot::Error::Option(errno)) => assert_eq!(errno, Errno::INVALID_ARGUMENT),
        Err(oneshot::Error::Connect(errno)) => {
            panic!("option rejection classified as connect: {errno:?}");
        }
        _ => panic!("missing option rejection"),
    }
}

#[test]
fn oneshot_rejects_outside() {
    use dope_core::{
        driver::route::indices::{Edge, SlotIndex},
        io::socket,
    };
    use dope_manifold::network::conn::oneshot;
    use dope_manifold::network::conn::oneshot::{Progress, Rejection};
    use o3::base::time::Positive;

    {
        let mut reports = Events(Vec::new());
        ().run(
            settings::Config::for_profile::<Profile>(),
            (),
            (),
            &mut reports,
            |(), _, core| {
                let (_, driver, _) = core.split();
                let cap = settings::FileSlots::fixed::<0, 1>().outbound();
                let held = Reserved::<Route>::try_new(driver.context(), cap)
                    .expect("oneshot descriptor reservation");
                let mut pool = oneshot::Pool::<Route, Box<u32>, socket::Inet, Shared>::prepare(
                    Edge::from(conn::Capacity::fixed::<1>()),
                    cap,
                    driver.context(),
                )
                .expect("oneshot storage");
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
                let request = slot::raw::Vacant::new(&mut request).insert(oneshot::Request {
                    address: socket::Inet::from(&addr),
                    options: option::Set::EMPTY,
                    authority: owner,
                    payload,
                    connect_deadline: until,
                    send_window: window,
                });
                let result = pool.try_send(&held, outside, request, driver.context());
                let (request, actual) = match result {
                    Err((request, Rejection::Outside(cause))) => {
                        Some((request.into_inner(), cause))
                    }
                    _ => None,
                }
                .expect("outside request must fail before submission");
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
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(
            reports.0.is_empty(),
            "unexpected reclaimed operations: {:?}",
            reports.0
        );
    };
}

struct Profile;

impl settings::Profile for Profile {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<4096, 65_536>();
    const RECEIVE: settings::Receive = settings::Receive::fixed::<1024, { 64 * 1024 }>();
}
