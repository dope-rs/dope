//! Explicit macro paths resolve the real renamed Cargo dependencies.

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
        executor::{Build as _, session::Session},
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
            Session::run_for(session, App { dummy: Dummy }, TIMEOUT, |app| {
                app.drive(fibers::fiber!('_, crate = ::fibers => async move {}))?;
                app.drive(renames::attributed())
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
