//! Explicit macro paths resolve the real renamed Cargo dependencies.

pub mod common;

use common::{macros::Text, native, renames::Check};
use dope_test::scope::Driver;
use engine::{
    core::driver::{ settings::claim},
    manifold::timing,
    runtime::executor::session::Completion,
};

#[test]
fn compile_alone() {
    let text = String::from("renamed");
    let plan = Text(&text, 7);
    let needs = claim::Needs::from_tree(&plan).expect("resolve renamed storage claims");
    let config = needs
        .resolve::<timing::Throughput>()
        .expect("resolve renamed storage layout");
    let mut report = Completion::new();
    Driver::new(config).try_run(
        plan,
        Check { report: &mut report },
        native::shutdown,
        |result| {
            result
                .ok()
                .expect("renamed native lifecycle")
                .expect("renamed fiber runtime completed")
                .expect("renamed fibers completed")
        },
    );
}
