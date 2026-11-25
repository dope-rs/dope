use dope_core::io::{fd::outbound::Reserved, socket::option};
pub mod common;

use std::{ net::SocketAddr, ops::ControlFlow, ptr, time::Instant};

use dope_core::{
    driver::{
        route::{KeyTag, Tag, table::conn},
        settings,
    },
    io::Reclaimed,
};
use dope_test::{
    reclaim::Reports,
    scope::{self, Driver},
};
use o3::buffer::storage::Shared;

use crate::common::rt::throughput;

type Route = KeyTag<23>;


fn finish(result: Result<(), scope::Error<'_, ()>>) {
    result
        .as_ref()
        .map_err(scope::Error::cause)
        .expect("native lifecycle");
}

#[test]
/// Linux-only pending creation; kqueue creates sockets synchronously.
fn retries_creation_cancel() {
    use std::env::consts;

    use dope_core::{
        driver::{
            result::SubmitCause,
            route::indices::{Edge, SlotIndex},
        },
        io::socket,
    };
    use dope_manifold::network::connection::oneshot;
    use dope_manifold::network::connection::oneshot::{Busy, Dispatch, Progress, Unsent};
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
    Driver::new(config).with_scope(
        |scope| {
            let mut driver = scope.context();
            let cap = conn::Capacity::fixed::<128>().into();
            let held = Reserved::<Route>::try_new(
                &driver,
                settings::FileSlots::fixed::<0, 129>().outbound(),
            )
            .expect("outbound reservation");
            let mut pool =
                oneshot::Pool::<Route, u16, socket::Inet, Shared>::prepare(base, cap, &mut driver)
                    .expect("oneshot pool");
            let window = Positive::from_secs::<1>();
            let until = driver.driver_ref().clock().now().clamp_add(window);
            for index in 0_u16..128 {
                let request = oneshot::Request::new(
                    socket::Inet::from_std(([127, 0, 0, 1], 32123).into()),
                    option::Set::EMPTY,
                    index,
                    Shared::try_copy(b"cancel").expect("cancel payload"),
                    until,
                    window,
                );
                let result = pool.try_send(&held, SlotIndex::from(index), request, &mut driver);
                if matches!(result, Dispatch::Sent) {
                    count += 1;
                    continue;
                }
                let error = match result {
                    Dispatch::Unsent(Unsent::Busy {
                        cause: Busy::Submit(error),
                        ..
                    }) => Some(error),
                    _ => None,
                }
                .expect("native submission queue full");
                assert_eq!(error.cause(), SubmitCause::Full);
                break;
            }
            assert!(count > 0 && count < 128, "submission queue saturated");
            assert!(matches!(
                pool.try_cancel(SlotIndex::ZERO, &mut driver),
                Ok(Progress::Complete {
                    authority: 0,
                    result: Err(oneshot::Error::Cancelled)
                })
            ));
            assert!(pool.has_retries());
            {
                // SAFETY: this scope retains the original pool through native quiescence.
                // Only creation and cancellation are submitted; no address or payload is lent.
                let mut io = unsafe { oneshot::raw::Io::new(&mut pool, &mut driver) };
                assert!(matches!(io.retry_one(), Err(error) if error.cause() == SubmitCause::Full));
            }
            assert!(pool.has_retries(), "full cancellation remains queued");
            let mut released = 0;
            scope.finish(true, |_, finish| pool.finish(finish, |_| released += 1));
            assert_eq!(
                released,
                count - 1,
                "cancelled authority returned exactly once"
            );
        },
        |event| reports.push(event),
        finish,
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
    use std::time::Duration;

    use dope_core::{
        Errno,
        driver::route::indices::{Edge, SlotIndex},
        io::{event::Kind, socket},
    };
    use dope_manifold::network::connection::oneshot;
    use dope_manifold::network::connection::oneshot::{Dispatch, Progress};
    use o3::base::time::Positive;

    let interval = option::Period::try_from(Duration::from_secs(i32::MAX as u64))
        .expect("ABI-representable period");
    let options = option::Set::new(None, None, None, None, None, Some(interval), None);
    let config = settings::Config::default()
        .with_queues(settings::QueueLayout::fixed::<64, 128>())
        .with_files(settings::FileSlots::fixed::<0, 2>());
    let mut reports = Reports::new(config, [Route::ROUTE]);
    let mut observed = None;
    Driver::new(config).with_scope(
        |scope| {
            let (_held, mut pool) = {
                let mut driver = scope.context();
                let cap = settings::FileSlots::fixed::<0, 1>().outbound();
                let held = Reserved::<Route>::try_new(
                    &driver,
                    settings::FileSlots::fixed::<0, 2>().outbound(),
                )
                .expect("oneshot descriptor reservation");
                let mut pool = oneshot::Pool::<Route, (), socket::Inet, Shared>::prepare(
                    Edge::from(conn::Capacity::fixed::<1>()),
                    cap,
                    &mut driver,
                )
                .expect("oneshot storage");
                let window = Positive::from_secs::<5>();
                let until = driver.driver_ref().clock().now().clamp_add(window);
                let request = oneshot::Request::new(
                    socket::Inet::from_std(([127, 0, 0, 1], 0).into()),
                    options,
                    (),
                    Shared::try_copy(b"option").expect("payload"),
                    until,
                    window,
                );
                assert!(
                    matches!(
                        pool.try_send(&held, SlotIndex::ZERO, request, &mut driver),
                        Dispatch::Sent
                    ),
                    "oneshot operation must be admitted before testing option rejection"
                );
                (held, pool)
            };
            for _ in 0..2 {
                let deadline = Instant::now()
                    .checked_add(Duration::from_secs(5))
                    .expect("establishment deadline");
                let event = loop {
                    let (_, mut driver, mut control) = scope.split();
                    let mut turn = control.begin();
                    if let ControlFlow::Break(event) = driver
                        .dispatch(turn.reactor(), |event, _| {
                            ControlFlow::Break(event.into_inner())
                        })
                        .expect("socket dispatch")
                    {
                        break event;
                    }
                    let left = deadline
                        .checked_duration_since(Instant::now())
                        .expect("socket establishment deadline");
                    driver
                        .wait(turn.reactor(), Some(left))
                        .expect("socket establishment wait");
                };
                let progress = {
                    let mut driver = scope.context();
                    // SAFETY: the original pool remains installed through completion
                    // and the explicit quiescence below, retaining address and payload.
                    let mut io = unsafe { oneshot::raw::Io::new(&mut pool, &mut driver) };
                    match event.into_kind() {
                        Kind::Socket(done) => io.socket(done),
                        Kind::Connect(done) => io.connect(done).ok().expect("connect owner"),
                        _ => panic!("unexpected establishment event"),
                    }
                };
                if let Progress::Complete { result, .. } = progress {
                    observed = Some(result);
                    break;
                }
            }
            scope.finish(true, |_, finish| pool.finish(finish, |_| {}));
        },
        |event| reports.push(event),
        finish,
    );
    let events = reports.events().expect("reclaimed operations");
    assert!(events.is_empty(), "unexpected reclamation: {events:?}");
    match observed.expect("terminal option rejection") {
        Err(oneshot::Error::Option(errno)) => assert_eq!(errno, Errno::INVALID_ARGUMENT),
        Err(oneshot::Error::Connect(errno)) => {
            panic!("option rejection classified as connect: {errno:?}");
        }
        _ => panic!("missing option rejection"),
    }
}

#[test]
fn oneshot_rejects_outside() {
    let mut reports = Vec::new();
    use dope_core::{
        driver::route::indices::{Edge, SlotIndex},
        io::socket,
    };
    use dope_manifold::network::connection::oneshot;
    use dope_manifold::network::connection::oneshot::{Dispatch, Progress, Unsent};
    use o3::base::time::Positive;

    throughput().with_driver(
        |mut driver| {
            let cap = settings::FileSlots::fixed::<0, 1>().outbound();
            let held =
                Reserved::<Route>::try_new(&driver, cap).expect("oneshot descriptor reservation");
            let mut pool = oneshot::Pool::<Route, Box<u32>, socket::Inet, Shared>::prepare(
                Edge::from(conn::Capacity::fixed::<1>()),
                cap,
                &mut driver,
            )
            .expect("oneshot storage");
            let outside = SlotIndex::from(1_u16);
            let cause = cap.excludes(outside).expect("excluded local position");
            assert_eq!(pool.try_cancel(outside, &mut driver).err(), Some(cause));
            assert!(matches!(
                pool.try_cancel(SlotIndex::ZERO, &mut driver),
                Ok(Progress::Idle)
            ));
            let mut cursor = u32::MAX;
            assert!(pool.cancel_next(&mut cursor, &mut driver).is_none());
            assert_eq!(cursor, u32::MAX);

            let addr = SocketAddr::from(([127, 0, 0, 1], 32123));
            let payload = Shared::try_copy(b"original-request-payload").expect("payload");
            let bytes = payload.as_slice().as_ptr();
            let owner = Box::new(73);
            let original = ptr::from_ref(&*owner);
            let window = Positive::from_secs::<7>();
            let until = driver.driver_ref().clock().now().clamp_add(window);
            let request = oneshot::Request::new(
                socket::Inet::from_std(addr),
                option::Set::EMPTY,
                owner,
                payload,
                until,
                window,
            );
            let result = pool.try_send(&held, outside, request, &mut driver);
            let (request, actual) = match result {
                Dispatch::Unsent(Unsent::Outside { request, cause }) => Some((request, cause)),
                _ => None,
            }
            .expect("outside request must fail before submission");
            assert_eq!(actual, cause);
            let parts = request.into_parts();
            assert_eq!(ptr::from_ref(&*parts.authority), original);
            assert_eq!(*parts.authority, 73);
            assert_eq!(parts.payload.as_slice().as_ptr(), bytes);
            assert_eq!(parts.payload.as_slice(), b"original-request-payload");
            assert_eq!(
                socket::Addr::copy_from(&parts.address).into_std().ok(),
                Some(addr)
            );
            assert_eq!(parts.connect_deadline.into_raw(), until.into_raw());
            assert_eq!(parts.send_window, window);
            assert!(!pool.has_io());
            assert!(pool.earliest().is_none());
        },
        |event| reports.push(event),
        finish,
    );
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}
