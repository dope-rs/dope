//! Explicit macro paths resolve the real renamed Cargo dependencies.

use fibers::{dope, fiber};
pub mod common;

use common::{
    fibers::{App, Dummy},
    macros::Text,
    native, renames,
};
use dope_test::harness::scenario::TIMEOUT;
use engine::{
    core::{
        driver::settings::claim,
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
    ().run(
        config,
        plan,
        (),
        &mut native::Report,
        |_, storage, session| {
            let domain = storage.pinned().get_ref();
            assert_eq!((domain.0.0, domain.1), ("renamed", 7));
            PROPAGATE
                .run(session, App { dummy: Dummy }, TIMEOUT, |app| {
                    let value = app.drive(
                        (),
                        fiber!('_ => async move {
                            mod dope {
                            pub(super) use engine::core::executor::task::Ready;
                            }
                            dope::Ready::new(7).await
                        }),
                    )?;
                    assert_eq!(value, 7);
                    app.drive((), renames::attributed())
                })
                .map_err(|cause| format!("{cause:?}"))
        },
        |result| {
            result
                .expect("renamed native lifecycle")
                .expect("renamed fiber runtime completed")
                .expect("renamed fibers completed")
        },
    );
}
