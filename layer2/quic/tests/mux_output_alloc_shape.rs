pub mod common;

use common::{
    recovery,
    retry::{BIND, ENDPOINT, Events as DriverEvents},
    runtime::gso::Events,
};
use dope::{core::driver::life::domain, runtime::shutdown};
use dope_quic::runtime::{
    endpoint::{self, client, config::Config},
    mux::builder,
};
use dope_test::alloc::Tracker;

#[test]
fn native_startup_preserves_output_failure_through_retirement() {
    let mut count = 0;
    let mut budget = None;
    let mut output_failure = false;
    loop {
        let plan = client::Plan::<1>::new(
            BIND,
            Config {
                outgoing_capacity: 2,
                outgoing_bytes_capacity: 2400,
                ..ENDPOINT
            },
        )
        .expect("original output limits");
        let settings = DriverEvents::settings(16, plan.as_ref()).expect("native claims");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let generation = recovery::executor(source, settings);
        let mut native = domain::Teardown::default();
        let mut report = ();
        let returned = generation.run(
            &mut native,
            (),
            (),
            |(), _, core| {
                let mut events = Events::default();
                let result: Result<
                    endpoint::Endpoint<'_, 1, &mut Events<'_, 1>>,
                    endpoint::BindError,
                > = match budget {
                    None => {
                        let (result, allocations) =
                            Tracker::count(|| plan.bind(&mut events, core.driver()));
                        count = allocations;
                        result
                    }
                    Some(budget) => {
                        Tracker::fail_after(budget, || plan.bind(&mut events, core.driver()))
                    }
                };
                let result = result.map(drop);
                assert!(events.received.is_none(), "{:?}", events.received);
                assert!(events.receive_error.is_none(), "{:?}", events.receive_error);
                assert!(events.rejected.is_none(), "{:?}", events.rejected);
                assert!(events.transmitted.is_empty(), "{:?}", events.transmitted);
                assert!(events.failed.is_none());
                stop.fire().expect("shutdown");
                result
            },
            &mut report,
        );
        let result = returned
            .as_ref()
            .map_err(|error| error.cause())
            .expect("native retirement retains the original bind result");
        match budget {
            None => {
                result.as_ref().expect("startup allocation baseline");
                assert!(count != 0);
                budget = Some(0);
            }
            Some(current) => {
                if let Err(endpoint::BindError::Mux(builder::Failure::Output {
                    packets,
                    bytes,
                    error,
                })) = result
                {
                    assert_eq!(packets.get(), 2);
                    assert_eq!(*bytes, 2400);
                    assert_eq!(*error, o3::alloc::Error::Exhausted);
                    output_failure = true;
                }
                if current + 1 == count {
                    break;
                }
                budget = Some(current + 1);
            }
        }
    }
    assert!(
        output_failure,
        "native startup reaches the original typed Output boundary"
    );
}

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();
