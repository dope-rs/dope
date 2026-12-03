pub mod common;

use common::{
    recovery,
    retry::{self, BIND, ENDPOINT},
    runtime::gso::Events,
};
use dope::{
    core::{driver::route::Id, io::Reclaimed},
    runtime::shutdown,
};
use dope_quic::runtime::{
    endpoint::{self, client, config::Config},
    mux::builder,
};
use dope_test::{alloc::Tracker, reclaim::Reports};

#[test]
fn retains_output_failure() {
    let mut count = 0;
    let mut budget = None;
    let mut failed = false;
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
        let settings = retry::Events::settings(16, plan.as_ref()).expect("native claims");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let executor = recovery::executor(source, settings);
        let mut report = Reports::new(settings, [Id::fixed::<1>()]);
        let returned = executor.run(
            (),
            (),
            |(), _, core| {
                let mut events = Events::default();
                let result: Result<
                    endpoint::Endpoint<'_, 1, &mut Events<'_, 1>>,
                    endpoint::BindError,
                > = match budget {
                    None => {
                        let (result, allocs) =
                            Tracker::count(|| plan.bind(&mut events, core.driver()));
                        count = allocs;
                        result
                    }
                    Some(budget) => {
                        Tracker::fail_after(budget, || plan.bind(&mut events, core.driver()))
                    }
                };
                let result = result.map(drop);
                assert!(events.error.is_none(), "{:?}", events.error);
                assert!(events.transmitted.is_empty(), "{:?}", events.transmitted);
                stop.fire().expect("shutdown");
                result
            },
            &mut report,
        );
        let result = returned
            .as_ref()
            .map_err(|error| error.cause())
            .expect("native retirement retains the original bind result");
        for event in report.events().expect("native retirement") {
            assert!(matches!(event, Reclaimed::Shutdown), "{event:?}");
        }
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
                    failed = true;
                }
                if current + 1 == count {
                    break;
                }
                budget = Some(current + 1);
            }
        }
    }
    assert!(
        failed,
        "native startup reaches the original typed Output boundary"
    );
}

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();
