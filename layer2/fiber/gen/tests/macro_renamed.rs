//! Explicit macro paths resolve the real renamed Cargo dependencies.
use fibers::session::Drive as _;

use fibers::fiber;
pub mod common;

use common::{
    fibers::{App, Dummy},
    macros::Text,
    native,
};
use dope_test::harness::scenario::TIMEOUT;
use engine::{
    core::{
        driver::{
            route::{KeyTag, lease},
            settings::claim,
        },
        executor::{Build as _, session::PROPAGATE},
    },
    manifold::timing,
};

#[test]
fn compile_alone() {
    let text = String::from("renamed");
    let plan = Text(&text, 7);
    let needs = claim::Needs::from_tree(&plan).expect("resolve renamed storage claims");
    let config = needs
        .resolve::<timing::Throughput>()
        .expect("resolve renamed storage layout");
    let mut place = Default::default();
    let native =
        ().try_build(config, &mut place)
            .unwrap_or_else(|error| panic!("{:?}", error.kind()));
    native
        .try_run(
            plan,
            (),
            |(), storage, session, _: &mut (), seed| {
                let (_, routes) = seed.split();
                let (routes, _) = routes.split();
                let (routes, _) = routes.split();
                let (routes, _) = routes.split();
                let (routes, _) = routes.split();
                let (routes, _) = routes.split();
                let (routes, _) = routes.split();
                let (routes, _) = routes.split();
                let (routes, _) = routes.split();
                let (routes, _) = routes.split();
                let (routes, _) = routes.split();
                let (routes, _) = routes.split();
                let (_, route) = routes.split();
                let (_claim, _) = lease::Claim::<KeyTag<11>>::new(route.rank::<11>().split().1);
                let domain = storage.pinned().get_ref();
                assert_eq!(*domain, ("renamed", 7));
                PROPAGATE
                    .run(session, App { dummy: Dummy }, TIMEOUT, |app| {
                        let value = app.drive(
                            (),
                            fiber!('_, fibers => async move {
                                mod dope {
                                pub(super) use fibers::task::Ready;
                                }
                                dope::Ready::new(7).await
                            }),
                        )?;
                        assert_eq!(value, 7);
                        app.drive((), Dummy::attributed())
                    })
                    .map_err(|cause| format!("{cause:?}"))
            },
            &mut native::Report,
        )
        .unwrap_or_else(|error| {
            panic!(
                "renamed native lifecycle: {:?}",
                error.cause().map_storage(|e| &e.cause)
            )
        })
        .expect("renamed fiber runtime completed")
        .expect("renamed fibers completed");
}
